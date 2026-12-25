"""Regression tests for v1.7.1 Commit 3: MCP security & CDC P0 fixes."""
from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional, Tuple

import pytest

from any2heliosdb.cdc.engine import drop_extract, extract_lag, list_extracts, run_extract, run_replicat
from any2heliosdb.cdc.registry import CdcRegistry
from any2heliosdb.cdc.sources.mssql_cdc import MssqlCdcSource
from any2heliosdb.cdc.sources.oracle_logminer import OracleLogMinerSource
from any2heliosdb.cdc.sources.postgres_logical import (
    PostgresLogicalSource,
    parse_change,
    parse_fields,
    slot_name,
)
from any2heliosdb.cdc.trail import Trail
from any2heliosdb.config.model import (
    CdcConfig,
    Options,
    ProjectConfig,
    SourceConfig,
    TargetConfig,
)
from any2heliosdb.constants import Edition, SourceDialect
from any2heliosdb.core.catalog_model import Column, DataType, DataTypeKind, PrimaryKey, Schema, Table
from any2heliosdb.core.change_record import INSERT, ChangeRecord
from any2heliosdb.errors import Any2HeliosError, ConfigError
from any2heliosdb.mcp.auth import ForbiddenError, Principal, Role
from any2heliosdb.mcp.protocol import FORBIDDEN, Dispatcher
from any2heliosdb.mcp.tools import build_catalog
from any2heliosdb.target.base import CapabilityMatrix


def _principal(role: Role) -> Principal:
    return Principal(role=role, token_id="tok_test")


def _mk_table(schema: str, name: str, pk_cols: List[str], cols: Optional[List[str]] = None) -> Table:
    col_names = cols or list(pk_cols) + ["val"]
    return Table(
        schema=schema,
        name=name,
        columns=[Column(name=c, data_type=DataType.of(DataTypeKind.TEXT)) for c in col_names],
        primary_key=PrimaryKey(name="pk_" + name, columns=list(pk_cols)) if pk_cols else None,
    )


# --- A2H-42: MCP security & RBAC ---------------------------------------------

def test_42_non_admin_restricted_to_named_configs_and_allowed_env(tmp_path, monkeypatch):
    cfg_dir = tmp_path / "cfgs"
    cfg_dir.mkdir()
    (cfg_dir / "good.toml").write_text(
        '[source]\ndialect = "sqlite"\ndatabase = ":memory:"\n'
        '[target]\ndriver = "psycopg"\nhost = "127.0.0.1"\n'
        'password_env = "ALLOWED_DB_PW"\n'
        '[options]\noutput_dir = "{}"\n'.format(str(tmp_path / "out").replace("\\", "/")),
        encoding="utf-8",
    )
    (cfg_dir / "bad_env.toml").write_text(
        '[source]\ndialect = "sqlite"\ndatabase = ":memory:"\n'
        '[target]\ndriver = "psycopg"\nhost = "127.0.0.1"\n'
        'password_env = "DISALLOWED_PW"\n',
        encoding="utf-8",
    )
    (cfg_dir / "mcp_env.toml").write_text(
        '[source]\ndialect = "sqlite"\ndatabase = ":memory:"\n'
        '[target]\ndriver = "psycopg"\nhost = "127.0.0.1"\n'
        'password_env = "A2H_MCP_CUSTOM"\n',
        encoding="utf-8",
    )
    (cfg_dir / "tokens_env.toml").write_text(
        '[source]\ndialect = "sqlite"\ndatabase = ":memory:"\n'
        '[target]\ndriver = "psycopg"\nhost = "127.0.0.1"\n'
        'password_env = "A2H_MCP_TOKENS"\n',
        encoding="utf-8",
    )
    outside = tmp_path / "outside.toml"
    outside.write_text(
        '[source]\ndialect = "sqlite"\ndatabase = ":memory:"\n'
        '[target]\ndriver = "psycopg"\nhost = "127.0.0.1"\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("ALLOWED_DB_PW", "ok")
    monkeypatch.setenv("A2H_MCP_TOKENS", "tok:admin")

    reg = build_catalog(config_dir=str(cfg_dir), allowed_env_vars=["ALLOWED_DB_PW"])
    disp = Dispatcher(reg)

    def _call(role: Role, tool: str, args: Dict[str, Any]) -> Dict[str, Any]:
        return disp.handle(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": args}},
            _principal(role),
        )

    # Inline config forbidden for viewer & operator
    for role in (Role.VIEWER, Role.OPERATOR):
        resp = _call(role, "validate_config", {"source": {"dialect": "sqlite", "database": ":memory:"}})
        assert resp["error"]["code"] == FORBIDDEN
        assert "admin" in resp["error"]["message"].lower()

    # Arbitrary path and traversal forbidden for viewer
    for bad_path in (str(outside), "../outside.toml", "sub/good.toml"):
        resp = _call(Role.VIEWER, "validate_config", {"config": bad_path})
        assert resp["error"]["code"] == FORBIDDEN

    # Named config inside config_dir works for viewer
    ok_resp = _call(Role.VIEWER, "validate_config", {"config": "good"})
    assert ok_resp["result"]["structuredContent"]["ok"] is True

    # Disallowed env var & A2H_MCP_* forbidden for viewer
    for cname in ("bad_env", "mcp_env", "tokens_env"):
        resp = _call(Role.VIEWER, "validate_config", {"config": cname})
        assert resp["error"]["code"] == FORBIDDEN

    # A2H_MCP_TOKENS forbidden even for ADMIN (and in direct SourceConfig resolution)
    adm_resp = _call(Role.ADMIN, "validate_config", {"config": str(cfg_dir / "tokens_env.toml")})
    assert adm_resp["error"]["code"] == FORBIDDEN
    with pytest.raises(ConfigError, match="A2H_MCP_TOKENS"):
        SourceConfig(dialect=SourceDialect.MYSQL, password_env="A2H_MCP_TOKENS").to_dsn()


def test_42_server_strips_tokens_env_and_smoke_test_role_and_list_extracts_no_side_effects(
    tmp_path, monkeypatch
):
    from any2heliosdb.mcp import server as mcp_server

    seen_env: Dict[str, Optional[str]] = {}

    def _fake_serve_stdio(reg, principal):
        seen_env["tokens_after_load"] = os.environ.get("A2H_MCP_TOKENS")

    monkeypatch.setenv("A2H_MCP_TOKENS", "secret-tok:admin")
    monkeypatch.setattr(mcp_server, "serve_stdio", _fake_serve_stdio)
    mcp_server.serve(transport="stdio", config_dir=str(tmp_path), allowed_env_vars="DB_PW")
    assert "A2H_MCP_TOKENS" not in os.environ
    assert seen_env["tokens_after_load"] is None

    # smoke_test requires OPERATOR and is not read-only
    reg = build_catalog()
    smoke = reg.get("smoke_test")
    assert smoke is not None
    assert smoke.role is Role.OPERATOR
    assert smoke.read_only is False
    assert smoke.to_meta()["annotations"]["readOnlyHint"] is False
    with pytest.raises(ForbiddenError):
        reg.call(_principal(Role.VIEWER), "smoke_test", {})

    # list_extracts creates neither output_dir nor cdc.db when absent
    missing_out = tmp_path / "never_created"
    cfg = ProjectConfig(options=Options(output_dir=str(missing_out)))
    assert list_extracts(cfg) == []
    assert not missing_out.exists()


# --- A2H-X06: PG slot ownership & project hashing ----------------------------

class _FakePgLogicalAdapter:
    def __init__(
        self,
        *,
        existing_slots: Optional[set] = None,
        rows: Optional[List[Tuple[str, str]]] = None,
        partition_rows: Optional[List[Tuple[str, str]]] = None,
        schema: Optional[Schema] = None,
    ) -> None:
        self.existing_slots = set(existing_slots or set())
        self.rows = list(rows or [])
        self.partition_rows = list(partition_rows or [])
        self.schema = schema or Schema("public", tables=[_mk_table("public", "orders", ["id"], ["id", "note"])])
        self.queries: List[Tuple[str, Tuple[Any, ...]]] = []
        self.advanced: List[Tuple[str, str]] = []
        self.dropped: List[str] = []
        self.closed = False

    def connect(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True

    def introspect_schema(self, schema=None) -> Schema:
        return self.schema

    def _q1(self, sql: str, *params: Any):
        self.queries.append((sql, params))
        low = sql.lower()
        if "from pg_replication_slots where slot_name" in low:
            slot = params[0]
            if slot in self.existing_slots:
                if "confirmed_flush_lsn" in low:
                    return ("0/10", "0/10")
                return (1,)
            return None
        if "pg_create_logical_replication_slot" in low:
            self.existing_slots.add(params[0])
            return (params[0], "0/10")
        if "pg_replication_slot_advance" in low:
            self.advanced.append((str(params[0]), str(params[1])))
            return (params[0], params[1])
        if "pg_drop_replication_slot" in low:
            self.existing_slots.discard(params[0])
            self.dropped.append(str(params[0]))
            return (None,)
        if "pg_current_wal_lsn" in low:
            return ("0/20",)
        if "pg_control_system" in low:
            return ("123456",)
        if "pg_control_checkpoint" in low:
            return ("1",)
        return None

    def _qall(self, sql: str, *params: Any):
        self.queries.append((sql, params))
        low = sql.lower()
        if "pg_partition_root" in low:
            return list(self.partition_rows)
        if "pg_logical_slot_peek_changes" in low:
            return list(self.rows)
        return []


def test_x06_slot_name_hashing_foreign_refusal_and_registry_persistence(tmp_path, monkeypatch):
    s_a = slot_name("orders", project_id="/proj/a")
    s_b = slot_name("orders", project_id="/proj/b")
    assert s_a != s_b
    assert slot_name("orders-eu", project_id="/proj/a") != slot_name("orders.eu", project_id="/proj/a")

    # Foreign slot already exists on server -> refuse to adopt
    foreign_adapter = _FakePgLogicalAdapter(existing_slots={s_a})
    src = PostgresLogicalSource(
        foreign_adapter, "public", foreign_adapter.schema.tables, "orders", slot=s_a, allow_existing=False
    )
    with pytest.raises(Any2HeliosError, match="refusing to adopt"):
        src.ensure_slot()

    # Brand-new extract creates hashed slot, persists in cdc.db, reuses on cycle 2,
    # and lag/drop target the persisted slot_name.
    out_dir = tmp_path / "out"
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.POSTGRESQL, schema="public"),
        options=Options(output_dir=str(out_dir)),
    )
    expected_slot = slot_name("orders", project_id=os.path.realpath(str(out_dir)))
    adapter = _FakePgLogicalAdapter()
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: adapter)

    run_extract(cfg, "orders")
    reg = CdcRegistry(str(out_dir / "cdc.db"))
    try:
        ext = reg.get("orders")
        assert ext is not None
        assert ext.slot_name == expected_slot
    finally:
        reg.close()

    # Second cycle reuses the persisted slot without refusing it
    run_extract(cfg, "orders")
    assert expected_slot in adapter.existing_slots

    lag = extract_lag(cfg, ext)
    assert lag is not None and lag["slot"] == expected_slot

    dropped = drop_extract(cfg, "orders")
    assert dropped["dropped_slot"] is True
    assert adapter.dropped == [expected_slot]


# --- A2H-41 & A2H-02: PG logical parser, UTC, partitions, strict failures ----

def test_41_02_pg_parser_multiline_quoted_schema_partitions_utc_and_fail_closed(tmp_path, monkeypatch):
    pk = {"ORDERS": ["id"]}
    known = {"ORDERS"}
    skipped_rels: Dict[str, int] = {}

    # Quoted schema/table + multiline text value containing "new-tuple:" and escaped quotes
    data = (
        'table "my.schema"."orders": UPDATE: '
        "old-key: id[integer]:1 "
        "new-tuple: id[integer]:1 note[text]:'line1\nnew-tuple: it''s line2'"
    )
    rec = parse_change(data, "my.schema", pk, known, skipped_relations=skipped_rels)
    assert rec is not None
    assert rec.table == "orders"
    assert rec.after["note"] == "line1\nnew-tuple: it's line2"

    # Wrong schema is ignored and counted (never collides on identical table name)
    other = parse_change(
        "table other.orders: INSERT: id[integer]:2 note[text]:'x'",
        "my.schema",
        pk,
        known,
        skipped_relations=skipped_rels,
    )
    assert other is None
    assert skipped_rels["other.orders"] == 1

    # TRUNCATE in captured schema raises
    with pytest.raises(Any2HeliosError, match="TRUNCATE"):
        parse_change("table public.orders: TRUNCATE:", "public", pk, known)

    # Malformed table line raises (never silently skipped)
    with pytest.raises(Any2HeliosError, match="unparseable"):
        parse_change("table public.orders: GARBAGE_OP: x", "public", pk, known)

    # Unterminated quoted value in parse_fields raises
    with pytest.raises(Any2HeliosError, match="unterminated"):
        parse_fields("note[text]:'unterminated")

    # Leaf partition persists in partition_map.json and survives detach across cycles
    out_dir = tmp_path / "pg_part"
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.POSTGRESQL, schema="public"),
        options=Options(output_dir=str(out_dir)),
    )
    tbl = _mk_table("public", "orders", ["id"], ["id", "note"])
    schema = Schema("public", tables=[tbl])
    ad1 = _FakePgLogicalAdapter(
        schema=schema,
        partition_rows=[("orders_2026_01", "orders")],
        rows=[
            ("0/10", "BEGIN 10"),
            ("0/11", "table public.orders_2026_01: INSERT: id[integer]:1 note[text]:'a'"),
            ("0/12", "COMMIT 10"),
        ],
    )
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: ad1)
    r1 = run_extract(cfg, "pext")
    assert r1["captured"] == 1
    assert any("SET TimeZone = 'UTC'" in q[0] for q in ad1.queries)
    trail = Trail(str(out_dir / "trail" / "pext"))
    recs1, _ = trail.read(0)
    assert recs1[0].table == "orders"

    # Cycle 2: leaf detached (no longer in pg_partition_root), still maps via persisted map
    ad2 = _FakePgLogicalAdapter(
        existing_slots=ad1.existing_slots,
        schema=schema,
        partition_rows=[],
        rows=[
            ("0/20", "BEGIN 11"),
            ("0/21", "table public.orders_2026_01: INSERT: id[integer]:2 note[text]:'b'"),
            ("0/22", "COMMIT 11"),
        ],
    )
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: ad2)
    r2 = run_extract(cfg, "pext")
    assert r2["captured"] == 1
    recs2, _ = trail.read(1)
    assert recs2[0].table == "orders"

    # Unparseable line in capture raises without advancing the slot
    ad3 = _FakePgLogicalAdapter(
        existing_slots=ad1.existing_slots,
        schema=schema,
        rows=[("0/30", "BEGIN 12"), ("0/31", "table public.orders: BOGUS: ???"), ("0/32", "COMMIT 12")],
    )
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: ad3)
    with pytest.raises(Any2HeliosError, match="unparseable"):
        run_extract(cfg, "pext")
    assert ad3.advanced == []


# --- A2H-03: MSSQL CDC whole-txn batching & retention check ------------------

class _FakeMssqlAdapter:
    def __init__(
        self,
        *,
        max_lsn: bytes,
        min_lsns: Dict[str, bytes],
        instances: List[Tuple[str, str]],
        change_rows: Dict[str, List[Tuple[Any, ...]]],
    ) -> None:
        self._max_lsn = max_lsn
        self._min_lsns = min_lsns
        self._instances = instances
        self._change_rows = change_rows
        self.queries: List[str] = []
        self.conn = self

    def cursor(self):
        parent = self

        class _Cur:
            description: List[Tuple[str]] = []
            _rows: List[Tuple[Any, ...]] = []

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql: str, params=()):
                parent.queries.append(sql)
                low = sql.lower()
                if "is_cdc_enabled" in low:
                    self.description = [("is_cdc_enabled",)]
                    self._rows = [(1,)]
                elif "fn_cdc_get_max_lsn" in low:
                    self.description = [("max_lsn",)]
                    self._rows = [(parent._max_lsn,)]
                elif "from cdc.change_tables" in low:
                    self.description = [("name",), ("capture_instance",)]
                    self._rows = list(parent._instances)
                elif "fn_cdc_get_min_lsn" in low:
                    self.description = [("min_lsn",)]
                    self._rows = [(parent._min_lsns.get(params[0]),)]
                elif "fn_cdc_increment_lsn" in low:
                    inc = (int.from_bytes(params[0], "big") + 1).to_bytes(10, "big")
                    self.description = [("inc",)]
                    self._rows = [(inc,)]
                elif "fn_cdc_get_all_changes_" in low:
                    self.description = [
                        ("__$start_lsn",),
                        ("__$seqval",),
                        ("__$operation",),
                        ("id",),
                        ("val",),
                    ]
                    for ci, rows in parent._change_rows.items():
                        if ci.lower() in low:
                            self._rows = list(rows)
                            break
                    else:
                        self._rows = []
                else:
                    self.description = []
                    self._rows = []

            def fetchall(self):
                return list(self._rows)

        return _Cur()


def test_03_mssql_never_cuts_mid_lsn_checks_retention_for_known_only_and_picks_newest():
    tbl = _mk_table("dbo", "orders", ["id"], ["id", "val"])
    lsn1 = (1).to_bytes(10, "big")
    lsn2 = (2).to_bytes(10, "big")
    lsn3 = (3).to_bytes(10, "big")
    lsn5 = (5).to_bytes(10, "big")

    # Single txn at lsn2 has 3 rows, capture_batch=2 -> takes all 3 rows whole!
    ad = _FakeMssqlAdapter(
        max_lsn=lsn5,
        min_lsns={"dbo_orders_v2": lsn2},
        instances=[("orders", "dbo_orders_v2")],
        change_rows={
            "dbo_orders_v2": [
                (lsn2, (1).to_bytes(10, "big"), 2, 1, "a"),
                (lsn2, (2).to_bytes(10, "big"), 2, 2, "b"),
                (lsn2, (3).to_bytes(10, "big"), 2, 3, "c"),
                (lsn3, (4).to_bytes(10, "big"), 2, 4, "d"),
            ]
        },
    )
    src = MssqlCdcSource(ad, "dbo", [tbl], known_instances={"dbo_orders_v2"})
    recs, adv_hex, _ = src.capture(lsn1.hex(), limit=2)
    assert len(recs) == 3
    assert [r.key["id"] for r in recs] == [1, 2, 3]
    assert adv_hex.lower() == "0x" + lsn2.hex().lower()
    assert any("ORDER BY ct.create_date DESC" in q for q in ad.queries)

    # Retention expired for previously known capture instance -> raise
    expired_ad = _FakeMssqlAdapter(
        max_lsn=lsn5,
        min_lsns={"dbo_orders_v2": lsn5},
        instances=[("orders", "dbo_orders_v2")],
        change_rows={"dbo_orders_v2": []},
    )
    with pytest.raises(Any2HeliosError, match="retention expired"):
        MssqlCdcSource(expired_ad, "dbo", [tbl], known_instances={"dbo_orders_v2"}).capture(lsn1.hex())

    # Newly added capture instance (not in known_instances) does NOT false-alarm
    recs_new, _, _ = MssqlCdcSource(
        expired_ad, "dbo", [tbl], known_instances={"other_table_ci"}
    ).capture(lsn1.hex())
    assert recs_new == []


# --- A2H-82: Oracle LogMiner strict PK logging, errors, batching, open txn ---

class _FakeOracleLmAdapter:
    def __init__(
        self,
        *,
        scn: int = 200,
        pk_flag: str = "YES",
        all_flag: str = "NO",
        log_rows: Optional[List[Tuple[Any, ...]]] = None,
        min_open_scn: Optional[int] = None,
    ) -> None:
        self._scn = scn
        self._pk_flag = pk_flag
        self._all_flag = all_flag
        self._log_rows = list(log_rows or [])
        self._min_open_scn = min_open_scn
        self.queries: List[str] = []
        self.conn = self

    def current_scn(self) -> int:
        return self._scn

    def cursor(self):
        class _Cur:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql: str, binds=None):
                return None

        return _Cur()

    def _qall(self, sql: str, **binds):
        self.queries.append(sql)
        low = sql.lower()
        if "supplemental_log_data_pk" in low:
            return [(self._pk_flag, self._all_flag)]
        if "v$archived_log" in low:
            return [("/arch/a.dbf",)]
        if "v$logfile" in low:
            return [("/redo/r.log",)]
        if "v$logmnr_contents" in low:
            return list(self._log_rows)
        if "v$transaction" in low:
            return [(self._min_open_scn,)] if self._min_open_scn is not None else []
        return []


def test_82_oracle_logminer_pk_supp_no_order_by_fail_closed_and_open_txn_rewind():
    tbl = _mk_table("HR", "ITEMS", ["TENANT_ID", "ITEM_ID"], ["TENANT_ID", "ITEM_ID", "NAME"])

    # PK=NO, ALL=NO -> error naming exact ALTER DATABASE statement
    bad = _FakeOracleLmAdapter(pk_flag="NO", all_flag="NO")
    with pytest.raises(
        Any2HeliosError, match=r"ALTER DATABASE ADD SUPPLEMENTAL LOG DATA \(PRIMARY KEY\) COLUMNS;"
    ):
        OracleLogMinerSource(bad, "HR", [tbl]).capture(100)

    # Unparseable SQL_REDO raises (never continue)
    unparse = _FakeOracleLmAdapter(
        log_rows=[(110, 1, "ITEMS", "NOT VALID INSERT SQL", "01", 1, 1, 1)]
    )
    with pytest.raises(Any2HeliosError, match="failed to parse SQL_REDO"):
        OracleLogMinerSource(unparse, "HR", [tbl]).capture(100)

    # Missing composite PK column raises
    partial_pk = _FakeOracleLmAdapter(
        log_rows=[(110, 1, "ITEMS", "INSERT INTO HR.ITEMS(TENANT_ID, NAME) VALUES (1, 'x');", "01", 1, 1, 1)]
    )
    with pytest.raises(Any2HeliosError, match="missing primary-key"):
        OracleLogMinerSource(partial_pk, "HR", [tbl]).capture(100)

    # Never cuts mid-SCN or mid-txn; drops ORDER BY scn, rs_id, ssn; rewinds for open v$transaction
    good = _FakeOracleLmAdapter(
        scn=200,
        min_open_scn=105,
        log_rows=[
            (110, 1, "ITEMS", "INSERT INTO HR.ITEMS(TENANT_ID, ITEM_ID, NAME) VALUES (1, 1, 'a');", "0A", 1, 1, 1),
            (110, 1, "ITEMS", "INSERT INTO HR.ITEMS(TENANT_ID, ITEM_ID, NAME) VALUES (1, 2, 'b');", "0A", 1, 1, 1),
            (112, 1, "ITEMS", "INSERT INTO HR.ITEMS(TENANT_ID, ITEM_ID, NAME) VALUES (1, 3, 'c');", "0A", 1, 1, 1),
            (120, 1, "ITEMS", "INSERT INTO HR.ITEMS(TENANT_ID, ITEM_ID, NAME) VALUES (1, 4, 'd');", "0B", 1, 1, 2),
        ],
    )
    recs, adv_scn, _ = OracleLogMinerSource(good, "HR", [tbl]).capture(100, limit=1)
    assert len(recs) == 3
    assert [r.key["ITEM_ID"] for r in recs] == [1, 2, 3]
    assert adv_scn == 104  # rewound below open txn start_scn=105
    logmnr_sql = next(q for q in good.queries if "v$logmnr_contents" in q.lower())
    assert "order by scn, rs_id, ssn" not in logmnr_sql.lower()


# --- A2H-45: trail_id persistence, missing meta, cursor past EOF, SQLite -----

def _fake_replicat_deps(monkeypatch, schema: Schema):
    class _Src:
        def connect(self):
            pass

        def close(self):
            pass

        def introspect_schema(self, s):
            return schema

    class _Tgt:
        dialect = "postgresql"

        def connect(self):
            pass

        def close(self):
            pass

        def probe_capabilities(self):
            return CapabilityMatrix(
                edition=Edition.POSTGRES,
                server_version="16.0",
                multi_statement_txn=False,
            )

        def execute(self, sql, params=None):
            return None

        def query(self, sql, params=None):
            return []

        def upsert(self, table, key_cols, cols, rows):
            return len(rows)

        def ping(self):
            return True

    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: _Src())
    return _Tgt()


def test_45_trail_id_purge_preservation_reset_missing_meta_and_cursor_past_eof(tmp_path, monkeypatch):
    out_dir = tmp_path / "cdc_out"
    tdir = out_dir / "trail" / "e1"
    trail = Trail(str(tdir))
    rec1 = ChangeRecord(op=INSERT, schema="public", table="items", key={"id": 1}, after={"id": 1, "val": "a"})
    trail.append([rec1])
    tid1 = trail.trail_id()
    assert tid1 is not None and len(tid1) == 32

    # _write_purged_meta preserves trail_id
    trail._write_purged_meta(10, 0)
    assert trail.trail_id() == tid1

    schema = Schema("public", tables=[_mk_table("public", "items", ["id"], ["id", "val"])])
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.MYSQL, schema="public"),
        target=TargetConfig(driver="psycopg"),
        options=Options(output_dir=str(out_dir)),
        cdc=CdcConfig(txn_apply="off"),
    )
    reg = CdcRegistry(str(out_dir / "cdc.db"))
    reg.register("e1", "public", ["items"])
    reg.set_apply_cursor("e1", 1, trail_id=tid1)
    reg.close()

    tgt = _fake_replicat_deps(monkeypatch, schema)

    # 1) Missing trail.meta while cursor > 0 and segments exist -> raise
    meta_path = tdir / "trail.meta"
    saved_meta = meta_path.read_text(encoding="utf-8")
    meta_path.unlink()
    with pytest.raises(Any2HeliosError, match="trail.meta is missing"):
        run_replicat(cfg, "e1", reconcile_deletes=False, target_driver=tgt)

    # 2) trail_id mismatch -> resets cursor to 0 and warns
    meta_obj = json.loads(saved_meta)
    meta_obj["trail_id"] = "deadbeef" * 4
    meta_path.write_text(json.dumps(meta_obj), encoding="utf-8")
    res = run_replicat(cfg, "e1", reconcile_deletes=False, target_driver=tgt)
    assert any("reset apply cursor to 0" in w for w in res["warnings"])
    assert res["read"] == 1
    # purged_lines=10 was preserved across _write_purged_meta + 1 record = global cursor 11
    assert res["cursor"] == 11

    # 3) cursor past end of trail (same trail_id) -> raise
    reg = CdcRegistry(str(out_dir / "cdc.db"))
    reg.set_apply_cursor("e1", 99, trail_id=meta_obj["trail_id"])
    reg.close()
    with pytest.raises(Any2HeliosError, match="past end of trail"):
        run_replicat(cfg, "e1", reconcile_deletes=False, target_driver=tgt)


def test_45_sqlite_capture_monotonic_watermark_from_trail_tail_after_crash(tmp_path):
    db_path = tmp_path / "src.db"
    import sqlite3

    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
    conn.execute("INSERT INTO items VALUES (1, 'a')")
    conn.commit()
    conn.close()

    out_dir = tmp_path / "sqlite_cdc"
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.SQLITE, database=str(db_path)),
        options=Options(output_dir=str(out_dir)),
    )
    r1 = run_extract(cfg, "sq1")
    assert r1["watermark"] == 1

    # Simulate crash after trail.append([2, 0]) and BEFORE set_watermark/save_state
    trail = Trail(str(out_dir / "trail" / "sq1"))
    trail.append([
        ChangeRecord(
            op=INSERT,
            schema="main",
            table="items",
            key={"id": 2},
            after={"id": 2, "val": "b"},
            source_pos=[5, 0],
        )
    ])
    r2 = run_extract(cfg, "sq1")
    assert r2["since"] == 5
    assert r2["watermark"] == 6

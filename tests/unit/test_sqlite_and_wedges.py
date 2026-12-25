"""Hermetic unit tests for Phase 4 wedges: SQLite 5th source, demo, diff, clone & app-impact."""
from __future__ import annotations

import datetime as _dt
import sqlite3
import xml.etree.ElementTree as ET
from decimal import Decimal

import pytest

from any2heliosdb.assess.impact import build_app_impact
from any2heliosdb.assess.render import render_html, render_text
from any2heliosdb.assess.report import build_report
from any2heliosdb.cdc.engine import extract_lag, list_extracts, run_extract, run_replicat
from any2heliosdb.clone import mask_value, run_clone
from any2heliosdb.config.model import Options, ProjectConfig, ProxyConfig, SourceConfig, TargetConfig
from any2heliosdb.config.store import build_source_adapter, build_type_registry, load_config, save_config
from any2heliosdb.constants import Edition, SourceDialect, TargetDriverKind
from any2heliosdb.core.catalog_model import (
    Column,
    DataType,
    DataTypeKind,
    PartitionInfo,
    PartitionType,
    Routine,
    RoutineKind,
    Schema,
    Table,
    TableOptions,
    Trigger,
    View,
)
from any2heliosdb.core.export import build_ddl
from any2heliosdb.demo import _DemoTargetDriver, run_demo
from any2heliosdb.errors import ConfigError
from any2heliosdb.mcp.auth import Principal, Role
from any2heliosdb.mcp.tools import build_catalog
from any2heliosdb.sandbox.ephemeral import split_sql_statements
from any2heliosdb.sources.base import SourceDsn
from any2heliosdb.sources.sqlite import SQLiteAdapter
from any2heliosdb.target.base import TargetDsn
from any2heliosdb.typemap.defaults import map_sqlite_type
from any2heliosdb.typemap.registry import TypeRegistry
from any2heliosdb.validate.diff import (
    render_diff_json,
    render_diff_junit,
    render_diff_markdown,
    render_diff_text,
    run_diff,
)


def _make_sample_sqlite(db_path: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(
            """
            PRAGMA foreign_keys = ON;
            CREATE TABLE departments (
                dept_id INTEGER PRIMARY KEY,
                dept_name VARCHAR(64) NOT NULL,
                active BOOLEAN NOT NULL
            );
            CREATE TABLE employees (
                emp_id INTEGER PRIMARY KEY AUTOINCREMENT,
                dept_id INTEGER NOT NULL REFERENCES departments,
                full_name VARCHAR(120) NOT NULL,
                email VARCHAR(120) NOT NULL,
                salary NUMERIC(10, 2) NOT NULL,
                hired_on DATE NOT NULL,
                updated_at TIMESTAMP NOT NULL,
                avatar BLOB
            );
            CREATE INDEX idx_emp_dept ON employees(dept_id);
            CREATE VIEW active_depts AS SELECT dept_id, dept_name FROM departments WHERE active = 1;
            CREATE TRIGGER trg_emp_ins AFTER INSERT ON employees BEGIN
                SELECT 1;
            END;
            INSERT INTO departments VALUES (1, 'Engineering', 1), (2, 'Sales', 0);
            INSERT INTO employees VALUES
                (10, 1, 'Alice Smith', 'alice@example.com', '125000.50', '2024-03-15', '2026-01-10 08:30:00', X'DEADBEEF'),
                (20, 1, 'Bob Jones', 'bob@example.com', '110000.00', '2025-05-01', '2026-02-01 12:00:00', X'0001'),
                (30, 2, 'Carol Diaz', 'carol@example.com', '98000.25', '2025-06-20', '2026-03-05 16:45:00', NULL);
            """
        )
        conn.commit()
    finally:
        conn.close()


def test_map_sqlite_type_and_adapter_introspection_and_stream(tmp_path):
    assert map_sqlite_type("BOOLEAN").kind is DataTypeKind.BOOLEAN
    assert map_sqlite_type("TINYINT(1)").kind is DataTypeKind.BOOLEAN
    assert map_sqlite_type("NUMERIC(12, 3)").sql() == "NUMERIC(12, 3)"
    assert map_sqlite_type("NVARCHAR(80)").sql() == "VARCHAR(80)"
    assert map_sqlite_type("BLOB").kind is DataTypeKind.BYTEA
    assert map_sqlite_type("INT").kind is DataTypeKind.BIGINT
    assert map_sqlite_type("REAL").kind is DataTypeKind.DOUBLE_PRECISION
    assert map_sqlite_type("").kind is DataTypeKind.TEXT

    db = str(tmp_path / "app.sqlite")
    _make_sample_sqlite(db)
    cfg = ProjectConfig(source=SourceConfig(dialect=SourceDialect.SQLITE, host="local", port=0, database=db))
    src = build_source_adapter(cfg)
    assert isinstance(src, SQLiteAdapter)
    src.connect()
    try:
        assert "SQLite" in src.server_version()
        schema = src.introspect_schema()
        assert [t.name for t in schema.tables] == ["departments", "employees"]
        emp = schema.tables[1]
        assert emp.primary_key is not None and emp.primary_key.columns == ["emp_id"]
        assert emp.foreign_keys and emp.foreign_keys[0].references_columns == ["dept_id"]
        assert any(idx.name == "idx_emp_dept" for idx in emp.indexes)
        assert len(schema.views) == 1 and "departments" in schema.views[0].definition
        assert len(schema.triggers) == 1 and schema.triggers[0].name == "trg_emp_ins"
        assert src.numeric_pk_bounds(emp, "emp_id") == (10, 30)
        assert src.exact_row_count(emp) == 3

        rows = list(
            src.stream_rows(
                emp,
                ["emp_id", "salary", "hired_on", "updated_at", "avatar"],
            )
        )
        assert isinstance(rows[0][1], Decimal)
        assert isinstance(rows[0][2], _dt.date)
        assert isinstance(rows[0][3], _dt.datetime)
        assert isinstance(rows[0][4], bytes) and rows[0][4] == b"\xde\xad\xbe\xef"
    finally:
        src.close()


def test_run_demo_end_to_end_and_artifacts(tmp_path):
    wdir = tmp_path / "demo_run"
    res = run_demo(work_dir=str(wdir), keep=True)
    assert res["ok"] is True
    assert res["tables"] == 4
    assert res["initial_rows"] == 314
    assert res["total_rows"] == 317
    assert res["cdc"]["mode"] == "sqlite_diff"
    assert res["cdc"]["captured"] == 6
    assert res["cdc"]["applied"] == 6
    assert len(res["steps"]) == 5
    assert res["elapsed_sec"] < 15.0
    assert res["validation"] == {
        "test": True,
        "test_count": True,
        "test_data": True,
        "diff": True,
    }
    assert (wdir / "migration_output" / "report.html").is_file()
    assert (wdir / "migration_output" / "schema.sql").is_file()
    assert (wdir / "migration_output" / "proxy.toml").is_file()
    assert (wdir / "migration_output" / "migration_impact.json").is_file()


def test_diff_detects_missing_extra_changed_and_emits_repair_sql(tmp_path, monkeypatch):
    src_db = str(tmp_path / "src.sqlite")
    tgt_db = str(tmp_path / "tgt.sqlite")
    _make_sample_sqlite(src_db)

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.SQLITE, host="local", port=0, database=src_db),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG, dbname=tgt_db),
        options=Options(output_dir=str(tmp_path / "out"), drop_existing=True, prefer_copy=False),
    )

    from any2heliosdb.core.orchestrator import migrate as run_migrate

    src = SQLiteAdapter(cfg.source.to_dsn())
    tgt = _DemoTargetDriver(TargetDsn(dbname=tgt_db))
    src.connect()
    tgt.connect()
    try:
        run_migrate(src, tgt, drop_existing=True, prefer_copy=False)
    finally:
        src.close()
        tgt.close()

    def _fake_build_tgt(c):
        return _DemoTargetDriver(TargetDsn(dbname=c.target.dbname))

    monkeypatch.setattr("any2heliosdb.config.store.build_target_driver", _fake_build_tgt)

    clean = run_diff(cfg, sample_rows=0, emit_repair_sql=True)
    assert clean.passed is True
    assert clean.repair_sql == ""

    # Introduce drift in target: delete emp 30 (missing), mutate emp 20 (changed), add emp 99 (extra).
    conn = sqlite3.connect(tgt_db)
    conn.execute("DELETE FROM employees WHERE emp_id = 30")
    conn.execute("UPDATE employees SET full_name = 'Bob Mutated' WHERE emp_id = 20")
    conn.execute(
        "INSERT INTO employees (emp_id, dept_id, full_name, email, salary, hired_on, updated_at, avatar) "
        "VALUES (99, 1, 'Ghost Row', 'ghost@x.io', '1.00', '2026-01-01', '2026-01-01 00:00:00', NULL)"
    )
    conn.commit()
    conn.close()

    drifted = run_diff(cfg, sample_rows=0, emit_repair_sql=True)
    assert drifted.passed is False
    emp_diff = next(t for t in drifted.tables if t.target_table == "employees")
    assert emp_diff.missing_pks == [[30]]
    assert emp_diff.mismatched_pks == [[20]]
    assert emp_diff.extra_pks == [[99]]
    assert "DELETE FROM employees WHERE emp_id = 99;" in drifted.repair_sql
    assert "INSERT INTO employees" in drifted.repair_sql
    assert "UPDATE employees SET" in drifted.repair_sql

    md = render_diff_markdown(drifted)
    assert "DRIFT" in md and "employees" in md
    assert "employees" in render_diff_text(drifted)
    assert '"passed": false' in render_diff_json(drifted).lower()
    junit_xml = render_diff_junit(drifted)
    root = ET.fromstring(junit_xml)
    assert root.attrib["failures"] == "1"

    # Execute generated repair SQL against the drifted target and re-verify zero drift.
    repair_drv = _DemoTargetDriver(TargetDsn(dbname=tgt_db))
    repair_drv.connect()
    try:
        for stmt in split_sql_statements(drifted.repair_sql):
            repair_drv.execute(stmt)
    finally:
        repair_drv.close()

    healed = run_diff(cfg, sample_rows=0, emit_repair_sql=True)
    assert healed.passed is True
    assert healed.repair_sql == ""


def test_clone_referential_subset_and_deterministic_pii_masking(tmp_path, monkeypatch):
    src_db = str(tmp_path / "src.sqlite")
    tgt_db = str(tmp_path / "tgt_clone.sqlite")
    _make_sample_sqlite(src_db)

    assert mask_value(None, "email") is None
    assert mask_value("a@b.com", "redact") == "[REDACTED]"
    assert mask_value("a@b.com", "email", seed="s1") == mask_value("a@b.com", "email", seed="s1")
    with pytest.raises(ConfigError):
        mask_value("x", "unknown_strategy")

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.SQLITE, host="local", port=0, database=src_db),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG, dbname=tgt_db),
        options=Options(output_dir=str(tmp_path / "out"), drop_existing=True, prefer_copy=False),
    )
    monkeypatch.setattr(
        "any2heliosdb.config.store.build_target_driver",
        lambda c: _DemoTargetDriver(TargetDsn(dbname=c.target.dbname)),
    )

    stats = run_clone(
        cfg,
        where_filters={"departments": "dept_id = 1"},
        masks={"employees.email": "email", "employees.full_name": "redact"},
        seed="unit-seed",
    )
    assert stats.rows["departments"] == 1
    assert stats.rows["employees"] == 2  # Carol (dept 2) filtered out automatically -> 0 orphans

    conn = sqlite3.connect(tgt_db)
    rows = conn.execute("SELECT emp_id, dept_id, full_name, email FROM employees ORDER BY emp_id").fetchall()
    conn.close()
    assert len(rows) == 2
    assert all(r[1] == 1 for r in rows)
    assert all(r[2] == "[REDACTED]" for r in rows)
    assert all(r[3].endswith("@example.invalid") for r in rows)
    assert rows[0][3] != "alice@example.com"


def test_app_impact_and_new_mcp_tools(tmp_path):
    db = str(tmp_path / "impact.sqlite")
    _make_sample_sqlite(db)
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.SQLITE, host="local", port=0, database=db),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG),
    )
    src = SQLiteAdapter(SourceDsn(database=db))
    src.connect()
    try:
        schema = src.introspect_schema()
    finally:
        src.close()

    impact = build_app_impact(cfg, schema, build_type_registry(cfg))
    assert impact["source_dialect"] == "sqlite"
    assert impact["summary"]["tables"] == 2
    assert impact["codekb_mcp_queries"]
    assert impact["codekb_mcp_queries"][0]["tool"] == "helios"

    # Verify new MCP tool visibility across RBAC roles and compact gateway profile.
    reg_full = build_catalog("full")
    viewer_tools = {t.name for t in reg_full.visible_to(Principal(role=Role.VIEWER, token_id="t"))}
    op_tools = {t.name for t in reg_full.visible_to(Principal(role=Role.OPERATOR, token_id="t"))}
    adm_tools = {t.name for t in reg_full.visible_to(Principal(role=Role.ADMIN, token_id="t"))}
    assert {"sharding_plan", "app_impact", "diff"}.issubset(viewer_tools)
    assert "clone" in op_tools and "clone" not in viewer_tools
    assert "cutover" in adm_tools and "cutover" not in op_tools

    reg_compact = build_catalog("compact")
    actions = reg_compact.call(Principal(role=Role.ADMIN, token_id="t"), "a2h_list_actions", {})
    names = {a["action"] for a in actions["actions"]}
    assert {"sharding_plan", "app_impact", "diff", "clone", "cutover"}.issubset(names)


def test_sqlite_snapshot_cdc_extract_and_replicat_cycle(tmp_path, monkeypatch):
    src_db = str(tmp_path / "cdc_src.sqlite")
    tgt_db = str(tmp_path / "cdc_tgt.sqlite")
    _make_sample_sqlite(src_db)

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.SQLITE, host="local", port=0, database=src_db),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG, dbname=tgt_db),
        options=Options(output_dir=str(tmp_path / "cdc_out"), drop_existing=True, prefer_copy=False),
    )

    from any2heliosdb.core.orchestrator import migrate as run_migrate

    src = SQLiteAdapter(cfg.source.to_dsn())
    tgt = _DemoTargetDriver(TargetDsn(dbname=tgt_db))
    src.connect()
    tgt.connect()
    try:
        run_migrate(src, tgt, drop_existing=True, prefer_copy=False)
    finally:
        src.close()
        tgt.close()

    monkeypatch.setattr(
        "any2heliosdb.config.store.build_target_driver",
        lambda c: _DemoTargetDriver(TargetDsn(dbname=c.target.dbname)),
    )

    # Initial baseline extract + idempotent replicat
    ext1 = run_extract(cfg, "s1")
    assert ext1["mode"] == "sqlite_diff"
    assert ext1["captured"] == 5
    rep1 = run_replicat(cfg, "s1")
    assert rep1["applied"] == 5

    # Live source mutations: child-before-parent delete, parent-before-child insert, update
    conn = sqlite3.connect(src_db)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("DELETE FROM employees WHERE emp_id = 30")
    conn.execute("DELETE FROM departments WHERE dept_id = 2")
    conn.execute("INSERT INTO departments VALUES (3, 'Platform', 1)")
    conn.execute(
        "INSERT INTO employees VALUES "
        "(40, 3, 'Dan Ng', 'dan@example.com', '130000.00', '2026-04-01', '2026-04-01 09:00:00', NULL)"
    )
    conn.execute("UPDATE employees SET salary = '135000.50' WHERE emp_id = 10")
    conn.commit()
    conn.close()

    exts = list_extracts(cfg)
    assert len(exts) == 1
    lag = extract_lag(cfg, exts[0])
    assert lag is not None and lag["mode"] == "sqlite_diff" and lag["pending_changes"] == 5

    ext2 = run_extract(cfg, "s1")
    assert ext2["captured"] == 5
    rep2 = run_replicat(cfg, "s1")
    assert rep2["applied"] == 5

    diff_after = run_diff(cfg, sample_rows=0)
    assert diff_after.passed is True


def test_tco_scorecard_flags_capability_hydration_and_config_roundtrip(tmp_path):
    schema = Schema(
        name="sales",
        tables=[
            Table(
                name="events",
                columns=[
                    Column("id", DataType.of(DataTypeKind.UUID), default="SYS_GUID()", nullable=False),
                    Column("payload", DataType(DataTypeKind.CUSTOM, custom="SYS.ANYDATA"), source_type="SYS.ANYDATA"),
                ],
                options=TableOptions(partition=PartitionInfo(PartitionType.RANGE, ["id"])),
            )
        ],
        routines=[Routine(name="sync_all", kind=RoutineKind.PROCEDURE, body="BEGIN NULL; END;")],
        triggers=[Trigger(name="tr_evt", table="events", timing="AFTER", events=["INSERT"], body="BEGIN NULL; END;")],
        mviews=[View(name="mv_daily", definition="SELECT count(*) FROM events", materialized=True)],
    )
    reg = TypeRegistry(SourceDialect.ORACLE)
    rep = build_report(schema, reg, edition=Edition.NANO)
    assert len(rep.table_readiness) == 1
    assert rep.table_readiness[0]["partitioned"] is True
    assert rep.table_readiness[0]["triggers"] == 1
    assert rep.table_readiness[0]["readiness_pct"] < 100.0
    flag_names = {f["feature"] for f in rep.licensing_flags}
    assert {"Table Partitioning", "Materialized Views", "Procedural Routines / Packages", "Database Triggers"}.issubset(flag_names)

    html = render_html(rep)
    txt = render_text(rep)
    assert "Per-Table Migration Readiness" in html
    assert "Enterprise Licensing" in html
    assert "Per-table readiness" in txt
    assert "Enterprise & lock-in complexity flags" in txt

    # Offline capability hydration passes uuidv7 preference through a2h export
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.POSTGRESQL, database="db"),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG),
        proxy=ProxyConfig(max_lag_seconds=30),
        capability={"target_edition": "nano", "uuidv7": True, "gen_random_uuid": False},
    )
    ddl_sql = build_ddl(cfg, schema)
    assert "DEFAULT uuidv7()" in ddl_sql

    cfg_file = tmp_path / "config.toml"
    save_config(cfg, str(cfg_file))
    reloaded = load_config(str(cfg_file))
    assert reloaded.proxy.max_lag_seconds == 30
    assert reloaded.capability["uuidv7"] is True

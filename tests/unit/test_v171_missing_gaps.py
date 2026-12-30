"""Regression tests for the 8 must-in v1.7.1 data-safety fixes.

Covers A2H-23, A2H-X08, A2H-X12, A2H-X13, A2H-X14, A2H-X18, A2H-X21, and A2H-X23
using pure fakes and stdlib sqlite3 (no optional DB drivers required).
"""
from __future__ import annotations

import datetime as _dt
import os
import sqlite3
import tempfile
from typing import List, Tuple

import pytest

from any2heliosdb.chunking.pk_range import compute_chunks
from any2heliosdb.config.model import Options, ProjectConfig, TargetConfig
from any2heliosdb.config.store import load_config
from any2heliosdb.constants import Edition, SourceDialect, TargetDriverKind
from any2heliosdb.core.catalog_model import (
    Column,
    DataType,
    DataTypeKind,
    PrimaryKey,
    Routine,
    RoutineKind,
    Schema,
    Table,
    View,
)
from any2heliosdb.core.manifest import Manifest
from any2heliosdb.core.orchestrator import migrate
from any2heliosdb.errors import Any2HeliosError, ConfigError, IntrospectionError
from any2heliosdb.proxy.cutover import _check_parity
from any2heliosdb.sandbox.branch import sandbox_branch_session
from any2heliosdb.sources.base import SourceDsn
from any2heliosdb.sources.postgres.adapter import PostgresAdapter
from any2heliosdb.sources.sqlite.adapter import SQLiteAdapter
from any2heliosdb.target.base import CapabilityMatrix
from any2heliosdb.target.mysql_driver import _normalize_mysql_row
from any2heliosdb.typemap.defaults import parse_target_type
from any2heliosdb.typemap.registry import TypeRegistry
from any2heliosdb.validate.data import _pk_sort_key
from any2heliosdb.validate.structure import run_test


def _simple_table(name: str = "items", pk_kind: DataTypeKind = DataTypeKind.INTEGER) -> Table:
    return Table(
        schema="public",
        name=name,
        columns=[
            Column("id", DataType.of(pk_kind), nullable=False),
            Column("val", DataType.of(DataTypeKind.TEXT)),
        ],
        primary_key=PrimaryKey(columns=["id"]),
    )


class _FakeSource:
    dialect = SourceDialect.POSTGRESQL

    def __init__(self, schema: Schema, rows: List[Tuple] | None = None) -> None:
        self._schema = schema
        self._rows = list(rows or [])

    def introspect_schema(self, schema=None) -> Schema:
        return self._schema

    def numeric_pk_bounds(self, table: Table, pk_col: str):
        return None

    def stream_rows(self, table: Table, columns, where=None, arraysize=1000):
        return iter(self._rows)

    def close(self) -> None:
        pass


class _FakeTarget:
    dialect = "postgres"

    def __init__(
        self,
        *,
        caps: CapabilityMatrix | None = None,
        query_fn=None,
        fail_pk: bool = False,
    ) -> None:
        self.capabilities = caps or CapabilityMatrix(edition=Edition.POSTGRES, copy_from_stdin=False)
        self.executed: List[str] = []
        self.inserted: List[Tuple[str, int]] = []
        self._query_fn = query_fn
        self._fail_pk = fail_pk

    def probe_capabilities(self):
        return self.capabilities

    def execute(self, sql: str, params=None) -> None:
        self.executed.append(sql)
        if self._fail_pk and "ADD PRIMARY KEY" in sql.upper():
            raise RuntimeError("duplicate key value violates unique constraint")

    def query(self, sql: str):
        if self._query_fn is not None:
            return self._query_fn(sql)
        return []

    def insert_rows(self, target_table: str, columns, rows) -> int:
        mat = list(rows)
        self.inserted.append((target_table, len(mat)))
        return len(mat)

    def copy_rows(self, target_table: str, columns, rows) -> int:
        return len(list(rows))

    def describe_columns(self, target_table: str) -> List[str]:
        return ["id", "val"]

    def close(self) -> None:
        pass


# --- X08: PG UUID/non-numeric PK bounds + SQLite non-int value ----------------
def test_x08_pg_numeric_pk_bounds_skips_uuid_and_falls_back():
    adapter = PostgresAdapter.__new__(PostgresAdapter)
    called = []

    def _q1(sql):
        called.append(sql)
        raise RuntimeError("function min(uuid) does not exist")

    adapter._q1 = _q1
    adapter._maybe_wrap_rls_error = lambda e, t: e
    adapter.default_schema = lambda: "public"

    uuid_tbl = _simple_table("docs", pk_kind=DataTypeKind.UUID)
    assert adapter.numeric_pk_bounds(uuid_tbl, "id") is None
    assert called == []

    # Even if column kind is unknown/INTEGER and DB raises a non-RLS error, fall back.
    int_tbl = _simple_table("docs_int", pk_kind=DataTypeKind.INTEGER)
    assert adapter.numeric_pk_bounds(int_tbl, "id") is None
    assert len(called) == 1


def test_x08_sqlite_numeric_pk_bounds_handles_text_value_in_int_pk():
    with tempfile.TemporaryDirectory() as td:
        db_path = os.path.join(td, "src.db")
        con = sqlite3.connect(db_path)
        con.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        # Force SQLite type affinity edge case via separate untyped-affinity table
        con.execute("CREATE TABLE u (id INT, val TEXT)")
        con.execute("INSERT INTO u VALUES ('abc', 'x')")
        con.commit()
        con.close()

        src = SQLiteAdapter(SourceDsn(database=db_path))
        src.connect()
        try:
            u_tbl = _simple_table("u", pk_kind=DataTypeKind.INTEGER)
            assert src.numeric_pk_bounds(u_tbl, "id") is None
        finally:
            src.close()


# --- X14: parse_target_type + short table.column key + unmatched validation ---
def test_x14_parse_target_type_and_registry_validation():
    num = parse_target_type("numeric")
    assert num.kind is DataTypeKind.NUMERIC and num.precision is None and num.sql() == "NUMERIC"
    dec = parse_target_type("decimal")
    assert dec.kind is DataTypeKind.DECIMAL and dec.precision is None and dec.sql() == "DECIMAL"
    assert parse_target_type("numeric(10, 2)").sql() == "NUMERIC(10, 2)"
    assert parse_target_type("character varying").sql() == "TEXT"
    assert parse_target_type("character varying(50)").sql() == "VARCHAR(50)"
    assert parse_target_type("varchar").sql() == "TEXT"
    assert parse_target_type("varchar(32)").sql() == "VARCHAR(32)"
    assert parse_target_type("timestamp with time zone").kind is DataTypeKind.TIMESTAMPTZ
    assert parse_target_type("timestamp without time zone").kind is DataTypeKind.TIMESTAMP

    reg = TypeRegistry(SourceDialect.POSTGRESQL)
    reg.apply_modify_type({"items.val": "numeric"})
    res = reg.resolve("text", table="items", column="val", schema="public")
    assert res.data_type.sql() == "NUMERIC"
    schema = Schema(name="public", tables=[_simple_table("items")])
    assert reg.unmatched_modify_type_keys(schema) == []

    bad_reg = TypeRegistry(SourceDialect.POSTGRESQL)
    bad_reg.apply_modify_type({"items.no_such_col": "bigint"})
    with pytest.raises(ValueError, match="unmatched"):
        migrate(_FakeSource(schema), _FakeTarget(), registry=bad_reg)


# --- X18: MySQL target UTC normalization --------------------------------------
def test_x18_mysql_normalize_aware_datetime_to_utc_naive():
    ist = _dt.timezone(_dt.timedelta(hours=5, minutes=30))
    aware = _dt.datetime(2026, 1, 2, 10, 0, 0, tzinfo=ist)
    row = _normalize_mysql_row((1, aware, "hello"))
    assert row == (1, _dt.datetime(2026, 1, 2, 4, 30, 0), "hello")
    assert row[1].tzinfo is None


# --- X13: --sandbox-branch refuses main and non-rehearsal existing branch -----
def test_x13_sandbox_branch_refuses_main_and_existing_foreign_branch(monkeypatch):
    cfg = ProjectConfig(target=TargetConfig(driver=TargetDriverKind.PSYCOPG, dbname="appdb"))
    with pytest.raises(ConfigError, match="main"):
        with sandbox_branch_session(cfg, "main"):
            pass

    executed: List[str] = []

    class _ListingTarget:
        def connect(self):
            pass

        def close(self):
            pass

        def query(self, sql):
            return [("feature_x", "user_work")]

        def execute(self, sql, params=None):
            executed.append(sql)

    monkeypatch.setattr("any2heliosdb.config.store.build_target_driver", lambda c: _ListingTarget())
    with pytest.raises(ConfigError, match="feature_x"):
        with sandbox_branch_session(cfg, "feature_x"):
            pass
    assert executed == []

    with sandbox_branch_session(cfg, "feature_x", replace_branch=True):
        pass
    assert any("DROP DATABASE BRANCH IF EXISTS feature_x" in s for s in executed)


# --- X12: drop_existing=False refuses overwriting views/mviews/routines -------
def test_x12_drop_existing_false_refuses_non_table_conflicts():
    schema = Schema(
        name="public",
        tables=[_simple_table("items")],
        views=[View(name="summary", definition="SELECT 1")],
        routines=[Routine(name="calc", kind=RoutineKind.FUNCTION, body="CREATE FUNCTION calc() RETURNS int AS $$ SELECT 1 $$ LANGUAGE sql")],
    )

    def _query(sql: str):
        if "pg_class" in sql:
            return [("summary", "v")]
        if "pg_proc" in sql:
            return [("calc",)]
        return []

    tgt = _FakeTarget(query_fn=_query)
    with pytest.raises(Any2HeliosError, match="drop_existing"):
        migrate(_FakeSource(schema), tgt, drop_existing=False)
    assert tgt.executed == []
    assert tgt.inserted == []


def test_drop_existing_defaults_to_false_across_config_store_and_orchestrator(tmp_path):
    assert Options().drop_existing is False
    cfg_file = tmp_path / "minimal.toml"
    cfg_file.write_text("[source]\ndialect = 'postgresql'\n", encoding="utf-8")
    assert load_config(str(cfg_file)).options.drop_existing is False

    schema = Schema(name="public", tables=[_simple_table("items")])
    tgt = _FakeTarget()
    stats = migrate(_FakeSource(schema, [(1, "a")]), tgt)
    assert stats.tables == 1
    assert not any("DROP TABLE" in s for s in tgt.executed)


def test_drop_existing_false_stops_on_existing_tables_touches_nothing():
    schema = Schema(name="public", tables=[_simple_table("items")])

    def _query(sql: str):
        if "pg_class" in sql:
            return [("items", "r")]
        return []

    tgt = _FakeTarget(query_fn=_query)
    with pytest.raises(Any2HeliosError, match=r"drop_existing") as ei:
        migrate(_FakeSource(schema, [(1, "a")]), tgt)
    assert "items" in str(ei.value)
    assert tgt.executed == []
    assert tgt.inserted == []


def test_drop_existing_false_resume_still_works_with_existing_tables():
    schema = Schema(name="public", tables=[_simple_table("items")])

    def _query(sql: str):
        if "pg_class" in sql:
            return [("items", "r")]
        return []

    tgt = _FakeTarget(query_fn=_query)
    stats = migrate(_FakeSource(schema, [(1, "a")]), tgt, drop_existing=False, do_schema=False)
    assert stats.tables == 1
    assert stats.rows == {"items": 1}
    assert tgt.inserted == [("items", 1)]
    assert not any("DROP TABLE" in s for s in tgt.executed)


def test_drop_existing_true_drops_and_recreates_as_before():
    schema = Schema(name="public", tables=[_simple_table("items")])

    def _query(sql: str):
        if "pg_class" in sql:
            return [("items", "r")]
        return []

    tgt = _FakeTarget(query_fn=_query)
    stats = migrate(_FakeSource(schema, [(1, "a")]), tgt, drop_existing=True)
    assert stats.tables == 1
    assert any("DROP TABLE IF EXISTS items CASCADE" in s for s in tgt.executed)
    assert any("CREATE TABLE items" in s for s in tgt.executed)
    assert tgt.inserted == [("items", 1)]


# --- X21: SQLite NULL PK count + NULL-safe _pk_sort_key -----------------------
def test_x21_sqlite_null_pk_rejected_and_sort_key_null_safe():
    with tempfile.TemporaryDirectory() as td:
        db_path = os.path.join(td, "nullpk.db")
        con = sqlite3.connect(db_path)
        con.execute("CREATE TABLE items (id INT PRIMARY KEY, val TEXT)")
        con.execute("INSERT INTO items VALUES (NULL, 'a'), (1, 'b')")
        con.commit()
        con.close()

        src = SQLiteAdapter(SourceDsn(database=db_path))
        src.connect()
        try:
            tbl = _simple_table("items", pk_kind=DataTypeKind.INTEGER)
            assert src.count_null_pk_rows(tbl, ["id"]) == 1
            with pytest.raises(ValueError, match="NULL"):
                compute_chunks(src, tbl, target_chunks=4)
        finally:
            src.close()

    assert _pk_sort_key((None,), [0]) < _pk_sort_key((1,), [0])
    assert _pk_sort_key((None,), [0]) < _pk_sort_key(("a",), [0])


# --- X23: Wrong/empty PG schema rejected across migrate and cutover -----------
def test_x23_empty_schema_rejected_unless_allow_empty(monkeypatch):
    empty = Schema(name="pubic", tables=[])
    with pytest.raises(ValueError, match="0 tables"):
        migrate(_FakeSource(empty), _FakeTarget())

    stats = migrate(_FakeSource(empty), _FakeTarget(), allow_empty=True)
    assert stats.tables == 0

    adapter = PostgresAdapter.__new__(PostgresAdapter)
    adapter.default_schema = lambda: "public"
    adapter._try_qall = lambda sql, *params: []
    adapter._qall = lambda sql, *params: []
    with pytest.raises((IntrospectionError, ValueError), match="does not exist"):
        adapter.introspect_schema("pubic")

    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: _FakeSource(empty))
    monkeypatch.setattr("any2heliosdb.config.store.build_target_driver", lambda c: _FakeTarget())
    monkeypatch.setattr("any2heliosdb.config.store.connect_both", lambda s, t: None)
    cfg = ProjectConfig(target=TargetConfig(driver=TargetDriverKind.PSYCOPG, dbname="appdb"))
    ok_c, ok_d, ok_f, errs = _check_parity(cfg, 10)
    assert not ok_c and not ok_d and not ok_f
    assert any("0 tables" in e for e in errs)


# --- A2H-23: deferred PK persisted, re-applied on resume, checked by test -----
def test_a2h23_deferred_pk_persisted_resumed_and_validated():
    schema = Schema(name="public", tables=[_simple_table("cust")])
    nano_caps = CapabilityMatrix(
        edition=Edition.NANO,
        copy_from_stdin=False,
        alter_add_pk=True,
        bulk_load_mode=True,
    )
    with tempfile.TemporaryDirectory() as td:
        mpath = os.path.join(td, "manifest.db")
        m = Manifest(mpath)
        m.set_deferred_pk_tables("run1", ["cust"])
        assert m.get_deferred_pk_tables("run1") == ["cust"]
        m.close()

        # Resume applies the deferred PK and clears the list on success.
        tgt = _FakeTarget(caps=nano_caps)
        stats = migrate(
            _FakeSource(schema, [(1, "a")]),
            tgt,
            drop_existing=False,
            do_schema=False,
            manifest_path=mpath,
            run_id="run1",
        )
        assert stats.failed_pks == 0
        assert any("ADD PRIMARY KEY" in s for s in tgt.executed)

        m2 = Manifest(mpath)
        assert m2.get_deferred_pk_tables("run1") == []
        m2.set_deferred_pk_tables("run1", ["cust"])
        m2.close()

        # PK creation failure surfaces via failed_pks.
        fail_tgt = _FakeTarget(caps=nano_caps, fail_pk=True)
        fail_stats = migrate(
            _FakeSource(schema, [(1, "a")]),
            fail_tgt,
            drop_existing=False,
            do_schema=False,
            manifest_path=mpath,
            run_id="run1",
        )
        assert fail_stats.failed_pks == 1

    # run_test detects a missing PK when catalog query is available.
    no_pk_tgt = _FakeTarget(query_fn=lambda sql: [("cust", None)])
    res = run_test(schema, no_pk_tgt)
    assert not res.passed
    assert any("primary key mismatch" in e.message for e in res.errors)

    has_pk_tgt = _FakeTarget(query_fn=lambda sql: [("cust", "id")])
    assert run_test(schema, has_pk_tgt).passed

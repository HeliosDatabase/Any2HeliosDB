"""Unit & regression tests for v1.7.1 Commit 2: diff repair & type-mapping P0 fixes.

Covers: A2H-46, A2H-51, A2H-06, A2H-47, A2H-48, A2H-84.
"""
from __future__ import annotations

import datetime as _dt
import sys
import types
from decimal import Decimal

import pytest

from any2heliosdb.cdc.replicat import Replicat
from any2heliosdb.config.model import Options, ProjectConfig, SourceConfig, TargetConfig
from any2heliosdb.constants import Edition, SourceDialect, TargetDriverKind
from any2heliosdb.core.catalog_model import Column, DataType, DataTypeKind, PrimaryKey, Schema, Table
from any2heliosdb.core.identifiers import _RESERVED, quote_ident
from any2heliosdb.sources.base import SourceDsn
from any2heliosdb.sources.mysql.adapter import _clean_coltype
from any2heliosdb.sources.oracle.adapter import OracleAdapter, _reconstruct_source_type
from any2heliosdb.sources.postgres.adapter import PostgresAdapter
from any2heliosdb.target.base import CapabilityMatrix, TargetDsn
from any2heliosdb.target.psycopg_driver import (
    PsycopgDriver,
    _coerce_binary_value,
    _coerce_text_value,
)
from any2heliosdb.typemap.defaults import (
    map_mssql_type,
    map_mysql_type,
    map_oracle_type,
    map_postgresql_type,
    map_sqlite_type,
)
from any2heliosdb.validate.diff import (
    _diff_one_table,
    _render_upsert,
    _sql_literal,
    render_diff_markdown,
    render_diff_text,
    run_diff,
)


# --- A2H-46: diff sample mode, truncation, dialect escaping ------------------
def test_46_sample_mode_looks_up_exact_source_keys_and_never_deletes():
    tbl = Table(
        name="sku",
        schema="public",
        columns=[
            Column("code", DataType.varchar(20), nullable=False),
            Column("price", DataType.numeric(10, 2)),
        ],
        primary_key=PrimaryKey(["code"]),
    )
    src_rows = [("a100", Decimal("1.00")), ("a101", Decimal("2.00"))]
    # Target returns an extra row if queried by ORDER BY LIMIT, but exact IN lookup returns only matching keys.
    queries = []

    class _Src:
        def exact_row_count(self, t): return 200
        def stream_rows(self, t, cols, where=None, arraysize=1000): return iter(src_rows)

    class _Tgt:
        dialect = "postgres"
        def query(self, sql, params=None):
            queries.append(sql)
            if "count(*)" in sql.lower():
                return [(200,)]
            assert "WHERE code IN ('a100', 'a101')" in sql
            # Include a surprise extra row to verify sample mode never emits DELETE for it.
            return [("a100", Decimal("1.00")), ("a101", Decimal("2.00")), ("a104", Decimal("9.00"))]

    td, ups, dels = _diff_one_table(
        _Src(), _Tgt(), tbl,
        sample_rows=2, max_errors=50, batch_size=100,
        preserve_case=False, emit_repair_sql=True, target_dialect="postgres",
    )
    assert td.passed is True
    assert td.extra_pks == []
    assert dels == []
    assert ups == []
    assert any("WHERE code IN" in q for q in queries)


def test_46_truncation_annotated_in_report_and_sql(monkeypatch):
    tbl = Table(
        name="items",
        schema="public",
        columns=[Column("id", DataType.of(DataTypeKind.INTEGER), nullable=False)],
        primary_key=PrimaryKey(["id"]),
    )
    schema = Schema("public", tables=[tbl])
    src_rows = [(i,) for i in range(10)]

    class _Src:
        def connect(self): pass
        def close(self): pass
        def introspect_schema(self, s=None): return schema
        def exact_row_count(self, t): return 10
        def stream_rows(self, t, cols, where=None, arraysize=1000): return iter(src_rows)

    class _Tgt:
        dialect = "postgres"
        def connect(self): pass
        def close(self): pass
        def describe_columns(self, t): return ["id"]
        def query(self, sql, params=None):
            if "count(*)" in sql.lower():
                return [(0,)]
            return []

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.POSTGRESQL),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG),
        options=Options(),
    )
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: _Src())
    rep = run_diff(cfg, sample_rows=0, max_errors=3, emit_repair_sql=True, target_driver=_Tgt())
    assert rep.passed is False
    td = rep.tables[0]
    assert td.truncated is True
    assert td.omitted_drifts == 7
    assert "7 additional difference(s) omitted" in td.note
    assert "WARNING:" in rep.repair_sql
    assert "7 additional difference(s) omitted" in rep.repair_sql
    assert "truncated" in render_diff_text(rep)
    assert "Truncation Warnings" in render_diff_markdown(rep)


def test_46_dialect_and_type_literal_escaping(monkeypatch):
    # PG: NaN, Infinity, JSON, arrays
    assert _sql_literal(float("nan"), DataType.of(DataTypeKind.DOUBLE_PRECISION), dialect="postgres") == "'NaN'::double precision"
    assert _sql_literal(Decimal("Infinity"), DataType.of(DataTypeKind.NUMERIC), dialect="postgres") == "'Infinity'::numeric"
    assert _sql_literal({"a": 1}, DataType.of(DataTypeKind.JSONB), dialect="postgres") == '\'{"a": 1}\'::jsonb'
    assert _sql_literal([1, 2], DataType.array_of(DataType.of(DataTypeKind.INTEGER)), dialect="postgres") == "'{1,2}'::integer[]"

    # MySQL: backslash & quote escaping + ON DUPLICATE KEY UPDATE + SET sql_mode header
    evil = "\\'; DELETE FROM users; -- "
    lit = _sql_literal(evil, DataType.of(DataTypeKind.TEXT), dialect="mysql")
    assert lit == "'\\\\\\'; DELETE FROM users; -- '"

    tbl = Table(
        name="users",
        schema="app",
        columns=[
            Column("id", DataType.of(DataTypeKind.INTEGER), nullable=False),
            Column("bio", DataType.of(DataTypeKind.TEXT)),
        ],
        primary_key=PrimaryKey(["id"]),
    )
    sql = _render_upsert(tbl, ["id", "bio"], ["id"], (1, evil), preserve_case=False, dialect="mysql")
    assert "ON DUPLICATE KEY UPDATE `bio` = VALUES(`bio`);" in sql
    assert "ON CONFLICT" not in sql

    schema = Schema("app", tables=[tbl])

    class _Src:
        def connect(self): pass
        def close(self): pass
        def introspect_schema(self, s=None): return schema
        def exact_row_count(self, t): return 1
        def stream_rows(self, t, cols, where=None, arraysize=1000): return iter([(1, evil)])

    class _MyTgt:
        dialect = "mysql"
        def connect(self): pass
        def close(self): pass
        def describe_columns(self, t): return ["id", "bio"]
        def query(self, sql, params=None):
            return [(0,)] if "count(*)" in sql.lower() else []

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.MYSQL),
        target=TargetConfig(driver=TargetDriverKind.MYSQL),
    )
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: _Src())
    rep = run_diff(cfg, sample_rows=0, emit_repair_sql=True, target_driver=_MyTgt())
    assert "SET sql_mode = REPLACE(@@sql_mode, 'NO_BACKSLASH_ESCAPES', '');" in rep.repair_sql
    assert "START TRANSACTION;" in rep.repair_sql
    assert "ON DUPLICATE KEY UPDATE" in rep.repair_sql


# --- A2H-51 & A2H-06 & A2H-48: psycopg COPY bpchar, json/interval, strict coercion
def test_51_bpchar_mapped_to_text_oid_and_json_falls_back_to_text():
    recorded = {}

    class _CP:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def set_types(self, types_list): recorded["types"] = list(types_list)
        def write_row(self, row): recorded.setdefault("rows", []).append(row)

    class _Cur:
        def __init__(self, oids):
            self._oids = oids
            self.description = [types.SimpleNamespace(type_code=o) for o in oids]
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql, params=None): pass
        def copy(self, stmt):
            recorded["stmt"] = stmt
            return _CP()

    class _Conn:
        autocommit = True
        def __init__(self, oids): self._oids = oids
        def cursor(self): return _Cur(self._oids)
        def transaction(self):
            class _Tx:
                def __enter__(self): return self
                def __exit__(self, *a): return False
            return _Tx()

    # bpchar (1042) mapped to text (25) in binary COPY
    d = PsycopgDriver(TargetDsn(), copy_format="binary", bulk_load_gucs=False)
    d.capabilities = CapabilityMatrix(edition=Edition.POSTGRES, copy_from_stdin=True, copy_binary=True)
    d._conn = _Conn([23, 1042])
    d.copy_rows("country", ["id", "code"], [(1, "US")])
    assert "FORMAT binary" in recorded["stmt"]
    assert recorded["types"] == [23, 25]

    # jsonb (3802) / json (114) / interval (1186) fall back to text COPY even when copy_format='binary'
    for text_oid in (114, 3802, 1186):
        recorded.clear()
        d._conn = _Conn([23, text_oid])
        d.copy_rows("doc", ["id", "payload"], [(1, '{"big":12345678901234567890.123456789}')])
        assert "FORMAT binary" not in recorded["stmt"]
        assert recorded["rows"] == [(1, '{"big":12345678901234567890.123456789}')]


def test_06_48_strict_bool_and_bytes_coercion():
    assert _coerce_binary_value(b"\x01", 16) is True
    assert _coerce_binary_value(b"\x00", 16) is False
    assert _coerce_text_value(b"\x01", 16) is True
    assert _coerce_text_value(b"\x00", 16) is False

    for fn in (_coerce_binary_value, _coerce_text_value):
        with pytest.raises(ValueError, match="BOOLEAN"):
            fn(2, 16)
        with pytest.raises(ValueError, match="BOOLEAN"):
            fn(-1, 16)
        with pytest.raises(ValueError, match="BOOLEAN"):
            fn(b"\x02", 16)
        with pytest.raises(ValueError, match="bytes"):
            fn(b"\x01", 25)
        with pytest.raises(ValueError, match="bytes"):
            fn(b"abc", 1043)


def test_51_48_pg_adapter_registers_text_loaders_for_json_and_interval(monkeypatch):
    registered = []

    class _Adapters:
        def register_loader(self, oid, loader):
            registered.append((oid, loader))

    class _FakeConn:
        prepare_threshold = 0
        adapters = _Adapters()
        def execute(self, sql): pass
        def close(self): pass

    fake_psycopg = types.SimpleNamespace(connect=lambda **kw: _FakeConn())
    fake_string = types.SimpleNamespace(TextLoader=object)
    fake_types = types.SimpleNamespace(string=fake_string)
    monkeypatch.setitem(sys.modules, "psycopg", fake_psycopg)
    monkeypatch.setitem(sys.modules, "psycopg.types", fake_types)
    monkeypatch.setitem(sys.modules, "psycopg.types.string", fake_string)

    adapter = PostgresAdapter(SourceDsn(host="h", port=5432, database="d", user="u"))
    adapter.connect()
    assert {oid for oid, _ in registered} == {114, 3802, 1186}


# --- A2H-06, A2H-47, A2H-84: type mappings & reserved words ------------------
def test_type_mappings_all_dialects():
    # SQLite
    assert map_sqlite_type("REAL").kind is DataTypeKind.DOUBLE_PRECISION
    assert map_sqlite_type("FLOAT4").kind is DataTypeKind.REAL
    assert map_sqlite_type("INTEGER").kind is DataTypeKind.BIGINT
    assert map_sqlite_type("INT").kind is DataTypeKind.BIGINT

    # Oracle
    assert map_oracle_type("FLOAT").kind is DataTypeKind.NUMERIC
    assert map_oracle_type("FLOAT(126)").kind is DataTypeKind.NUMERIC
    assert map_oracle_type("FLOAT(53)").kind is DataTypeKind.DOUBLE_PRECISION
    assert map_oracle_type("FLOAT(24)").kind is DataTypeKind.DOUBLE_PRECISION
    assert map_oracle_type("BINARY_FLOAT").kind is DataTypeKind.REAL
    assert map_oracle_type("BINARY_DOUBLE").kind is DataTypeKind.DOUBLE_PRECISION

    # MySQL
    assert _clean_coltype("int unsigned zerofill") == "int unsigned"
    assert map_mysql_type("BIT(1)").kind is DataTypeKind.BOOLEAN
    assert map_mysql_type("BIT(8)").sql() == "BIT(8)"
    assert map_mysql_type("SMALLINT UNSIGNED").kind is DataTypeKind.INTEGER
    assert map_mysql_type("INT UNSIGNED").kind is DataTypeKind.BIGINT
    assert map_mysql_type("BIGINT UNSIGNED").sql() == "NUMERIC(20, 0)"
    assert map_mysql_type("DATETIME(3)").kind is DataTypeKind.TIMESTAMP
    assert map_mysql_type("TIMESTAMP(6)").kind is DataTypeKind.TIMESTAMP
    assert map_mysql_type("TIME(3)").kind is DataTypeKind.TIME
    assert map_mysql_type("BINARY(16)").kind is DataTypeKind.BYTEA
    assert map_mysql_type("VARBINARY(64)").kind is DataTypeKind.BYTEA
    assert map_mysql_type("FLOAT(7,3)").kind is DataTypeKind.REAL
    assert map_mysql_type("DOUBLE(10,2)").kind is DataTypeKind.DOUBLE_PRECISION

    # MSSQL
    assert map_mssql_type("DATETIME2(7)").kind is DataTypeKind.TIMESTAMP
    assert map_mssql_type("DATETIMEOFFSET(7)").kind is DataTypeKind.TIMESTAMPTZ
    assert map_mssql_type("TIME(7)").kind is DataTypeKind.TIME
    assert map_mssql_type("BINARY(16)").kind is DataTypeKind.BYTEA
    assert map_mssql_type("VARBINARY(100)").kind is DataTypeKind.BYTEA
    assert map_mssql_type("ROWVERSION").kind is DataTypeKind.BYTEA

    # PostgreSQL unbounded varchar -> TEXT
    assert map_postgresql_type("VARCHAR").sql() == "TEXT"
    assert map_postgresql_type("character varying").sql() == "TEXT"
    assert map_postgresql_type("VARCHAR(40)").sql() == "VARCHAR(40)"


def test_06_full_pg_reserved_word_quoting():
    assert len(_RESERVED) >= 101
    for word in ("full", "left", "right", "like", "is", "join", "cross", "natural", "outer", "inner", "ilike", "similar"):
        assert quote_ident(word) == f'"{word}"'


# --- A2H-47: Oracle fetch_decimals, FLOAT(p), UTC tstz, reconcile_deletes ----
def test_47_oracle_fetch_decimals_float_precision_and_utc_tstz(monkeypatch):
    defaults = types.SimpleNamespace(fetch_lobs=True, fetch_decimals=False)
    executed = []

    class _Cur:
        arraysize = 0
        prefetchrows = 0
        def execute(self, sql): executed.append(sql)
        def fetchmany(self, n):
            if not getattr(self, "_done", False):
                self._done = True
                return [(1, _dt.datetime(2026, 1, 1, 4, 30, 0))]
            return []
        def close(self): pass

    class _Conn:
        def cursor(self): return _Cur()
        def close(self): pass

    fake_oracledb = types.SimpleNamespace(defaults=defaults, connect=lambda **kw: _Conn())
    monkeypatch.setitem(sys.modules, "oracledb", fake_oracledb)

    adapter = OracleAdapter(SourceDsn(host="h", port=1521, service_name="X", user="u"))
    adapter.connect()
    assert defaults.fetch_lobs is False
    assert defaults.fetch_decimals is True
    assert _reconstruct_source_type("FLOAT", 22, 126, None, 0) == "FLOAT(126)"
    assert _reconstruct_source_type("FLOAT", 22, 24, None, 0) == "FLOAT(24)"

    tbl = Table(
        name="EV",
        schema="HR",
        columns=[
            Column("ID", DataType.decimal(10, 0)),
            Column("AT", DataType.of(DataTypeKind.TIMESTAMPTZ)),
        ],
    )
    rows = list(adapter.stream_rows(tbl, ["ID", "AT"]))
    assert 'SYS_EXTRACT_UTC("AT") AS "AT"' in executed[0]
    assert rows[0][1].tzinfo == _dt.timezone.utc


def test_47_reconcile_deletes_normalizes_decimal_and_tz_keys():
    tbl = Table(
        name="t",
        schema="HR",
        columns=[
            Column("k_num", DataType.numeric(6, 2)),
            Column("k_ts", DataType.of(DataTypeKind.TIMESTAMPTZ)),
        ],
        primary_key=PrimaryKey(["k_num", "k_ts"]),
    )
    schema = Schema("HR", tables=[tbl])
    ist = _dt.timezone(_dt.timedelta(hours=5, minutes=30))

    class _Src:
        def stream_rows(self, t, cols):
            return iter([
                (10.1, _dt.datetime(2026, 1, 1, 10, 0, 0, tzinfo=ist)),
            ])

    class _Tgt:
        def __init__(self):
            self.deleted = []
        def select_keys(self, t, kcols):
            return [
                (Decimal("10.10"), _dt.datetime(2026, 1, 1, 4, 30, 0, tzinfo=_dt.timezone.utc)),
                (Decimal("99.00"), _dt.datetime(2026, 1, 1, 4, 30, 0, tzinfo=_dt.timezone.utc)),
            ]
        def delete_keys(self, t, kcols, keys):
            self.deleted.extend(keys)
            return len(keys)

    tgt = _Tgt()
    deleted, warns = Replicat(tgt, schema).reconcile_deletes(_Src())
    assert warns == []
    assert deleted == 1
    assert tgt.deleted == [[Decimal("99.00"), _dt.datetime(2026, 1, 1, 4, 30, 0, tzinfo=_dt.timezone.utc)]]

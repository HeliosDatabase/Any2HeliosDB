"""Hermetic unit tests for NanoEmbeddedDriver (target.driver = 'nano_embedded')."""
from __future__ import annotations

import datetime as _dt
import sys
import types
import uuid
from decimal import Decimal

import pytest

from any2heliosdb.config.model import ProjectConfig, SourceConfig, TargetConfig
from any2heliosdb.config.store import build_target_driver
from any2heliosdb.constants import Edition, TargetDriverKind
from any2heliosdb.errors import TargetConnectionError
from any2heliosdb.target.base import TargetDsn
from any2heliosdb.target.nano_embedded import (
    _EMBEDDED_WRITERS,
    NanoEmbeddedDriver,
    _coerce_embedded_param,
    _translate_percent_s,
)


def _assert_py_to_value_compat(v):
    """Mirror Nano/bindings/python/src/lib.rs py_to_value type restrictions."""
    if v is None or isinstance(v, (bool, float, str, bytes)):
        return
    if isinstance(v, int):
        assert -(1 << 63) <= v <= (1 << 63) - 1
        return
    if isinstance(v, list):
        assert all(isinstance(x, float) for x in v)
        return
    raise TypeError("unsupported FFI param type: {}".format(type(v)))


class _FakeEmbeddedDB:
    instances = {}

    def __init__(self, path):
        self.path = path
        self.executed = []
        self.many = []
        self.queries = []
        self.flushed = 0
        self.info_cols = [("id",), ("name",)]
        self.table_exists = True

    @classmethod
    def in_memory(cls):
        return cls(":memory:")

    def query(self, sql, params=None):
        if params:
            for p in params:
                _assert_py_to_value_compat(p)
        self.queries.append((sql, list(params) if params is not None else None))
        if "information_schema.columns" in sql:
            return [{"column_name": c[0]} for c in self.info_cols]
        if "FROM missing" in sql:
            raise RuntimeError("relation missing does not exist")
        if "VALUES (-1)" in sql or "VALUES (1, 999)" in sql:
            raise RuntimeError("constraint violation")
        if "SELECT 1" in sql or "SELECT version()" in sql or "SELECT uuidv7()" in sql:
            return [{"col": 1}]
        return [{"id": 1, "name": "alice"}]

    def execute(self, sql, params=None):
        if params:
            for p in params:
                _assert_py_to_value_compat(p)
        self.executed.append((sql, list(params) if params is not None else None))
        if "VALUES (-1)" in sql or "VALUES (1, 999)" in sql:
            raise RuntimeError("constraint violation")
        return 1

    def execute_many(self, sql, rows):
        for r in rows:
            for p in r:
                _assert_py_to_value_compat(p)
        self.many.append((sql, [list(r) for r in rows]))
        return len(rows)

    def flush(self):
        self.flushed += 1


@pytest.fixture
def fake_heliosdb_nano(monkeypatch):
    _EMBEDDED_WRITERS.clear()
    mod = types.ModuleType("heliosdb_nano")
    mod.__version__ = "5.0.1"
    mod.EmbeddedDatabase = _FakeEmbeddedDB
    monkeypatch.setitem(sys.modules, "heliosdb_nano", mod)
    yield mod
    _EMBEDDED_WRITERS.clear()


def test_percent_s_translator_ignores_literals_and_identifiers():
    sql = "INSERT INTO \"weird%s\" (a, b, c) VALUES (%s, 'lit %s %% here', %s) -- %s"
    assert _translate_percent_s(sql) == (
        "INSERT INTO \"weird%s\" (a, b, c) VALUES ($1, 'lit %s %% here', $2) -- $3"
    )
    assert _translate_percent_s("SELECT 50%%, %s") == "SELECT 50%, $1"


def test_coerce_embedded_param_matches_ffi_surface():
    u = uuid.uuid4()
    values = [
        None,
        True,
        42,
        1 << 70,  # bigint beyond i64 -> str
        3.14,
        Decimal("99.95"),
        _dt.datetime(2026, 12, 10, 8, 30, 0),
        _dt.date(2026, 12, 10),
        _dt.time(8, 30, 0),
        u,
        bytearray(b"abc"),
        memoryview(b"xyz"),
        [0.1, 0.2],
        ["a", "b"],
        {"k": "v"},
    ]
    coerced = [_coerce_embedded_param(v) for v in values]
    for item in coerced:
        _assert_py_to_value_compat(item)
    assert coerced[1] is True
    assert coerced[3] == str(1 << 70)
    assert coerced[5] == "99.95"
    assert coerced[9] == str(u)
    assert coerced[12] == [0.1, 0.2]
    assert coerced[13] == '["a", "b"]'
    assert coerced[14] == '{"k": "v"}'


def test_missing_dependency_raises_target_connection_error(monkeypatch):
    monkeypatch.setitem(sys.modules, "heliosdb_nano", None)
    drv = NanoEmbeddedDriver(TargetDsn(dbname=":memory:"))
    with pytest.raises(TargetConnectionError, match="nano-embedded"):
        drv.connect()


def test_refcounted_shared_writer_lifecycle_and_probe(tmp_path, fake_heliosdb_nano):
    db_dir = str(tmp_path / "app.nano")
    cfg = ProjectConfig(
        source=SourceConfig(),
        target=TargetConfig(driver=TargetDriverKind.NANO_EMBEDDED, dbname=db_dir),
    )
    d1 = build_target_driver(cfg)
    d2 = build_target_driver(cfg)
    assert isinstance(d1, NanoEmbeddedDriver)
    d1.connect()
    d2.connect()
    assert d1.db is d2.db  # single RocksDB writer shared cleanly

    cm = d1.probe_capabilities()
    assert cm.edition is Edition.NANO
    assert cm.copy_from_stdin is False
    assert cm.on_conflict is True
    assert cm.batch_upsert is True
    assert cm.alter_add_pk is True
    assert cm.enforces_check is True
    assert cm.enforces_fk is True

    d1.close()
    assert len(_EMBEDDED_WRITERS) == 1
    d2.close()
    assert len(_EMBEDDED_WRITERS) == 0


def test_in_memory_writes_flush_and_describe_columns(fake_heliosdb_nano):
    drv = NanoEmbeddedDriver(TargetDsn(dbname=":memory:"))
    drv.connect()
    try:
        assert drv.describe_columns("hr.emp") == ["id", "name"]
        drv.db.info_cols = []
        assert drv.describe_columns("emp") == ["id", "name"]
        with pytest.raises(RuntimeError, match="does not exist"):
            drv.describe_columns("missing")

        n = drv.copy_rows("emp", ["id", "amt"], [(1, Decimal("10.50")), (2, Decimal("20.00"))])
        assert n == 2
        assert drv.db.flushed >= 1
        assert drv.db.many[0][0] == "INSERT INTO emp (id, amt) VALUES ($1, $2)"
        assert drv.db.many[0][1] == [[1, "10.50"], [2, "20.00"]]

        assert drv.load_range("emp", ["id", "amt"], [(1, Decimal("1.00"))], where="id = 1") == 1
        assert drv.db.executed[-1][0] == "DELETE FROM emp WHERE id = 1"

        assert drv.upsert("emp", ["id"], ["id", "name"], [(1, "a"), (1, "b")]) == 1
        assert "ON CONFLICT" in drv.db.many[-1][0]
        assert drv.db.many[-1][1] == [[1, "b"]]

        assert drv.update_columns("emp", ["id"], ["name"], [("c", 1)]) == 1
        assert "UPDATE emp SET name = $1 WHERE id = $2" in drv.db.many[-1][0]

        assert drv.delete_keys("emp", ["id"], [(1,), (2,)]) == 2
        assert "DELETE FROM emp WHERE id = $1" in drv.db.many[-1][0]
    finally:
        drv.close()

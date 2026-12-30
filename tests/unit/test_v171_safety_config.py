"""Unit & regression tests for v1.7.1 Commit 1: data-safety & config P0 fixes.

Covers: A2H-X01, A2H-X02, A2H-61, A2H-X31, A2H-X04, A2H-X07, A2H-35.
"""
from __future__ import annotations

import os
import pathlib
import re
import stat
import sys
import tempfile
import types

import pytest
from typer.testing import CliRunner

from any2heliosdb import cli
from any2heliosdb.clone import run_clone
from any2heliosdb.config.model import Options, ProjectConfig, SourceConfig, TargetConfig
from any2heliosdb.config.store import load_config, save_config
from any2heliosdb.config import wizard
from any2heliosdb.constants import Edition, SourceDialect, TargetDriverKind
from any2heliosdb.core import manifest as M
from any2heliosdb.core.catalog_model import Column, DataType, DataTypeKind, PrimaryKey, Schema, Table, UserType
from any2heliosdb.core.loader import ResumableLoader
from any2heliosdb.core.manifest import Manifest
from any2heliosdb.core.orchestrator import (
    assert_distinct_config_targets,
    assert_distinct_source_and_target,
    migrate,
)
from any2heliosdb.errors import Any2HeliosError, ConfigError, IntrospectionError, SourceConnectionError
from any2heliosdb.sources.base import SourceDsn
from any2heliosdb.sources.postgres.adapter import PostgresAdapter
from any2heliosdb.target.base import CapabilityMatrix, TargetDsn


# --- A2H-X01: same-database guard --------------------------------------------
class _AdvisorySource:
    dialect = SourceDialect.POSTGRESQL

    def __init__(self, dsn, same_db: bool, schema: str = "public"):
        self.dsn = dsn
        self._same_db = same_db
        self._schema = schema
        self.queries = []
        self.unlocked = []

    def _q1(self, sql: str):
        self.queries.append(sql)
        if "pg_try_advisory_lock" in sql:
            return (not self._same_db,)
        if "pg_advisory_unlock" in sql:
            self.unlocked.append(sql)
            return (True,)
        if "current_schema" in sql:
            return (self._schema,)
        return None


class _AdvisoryTarget:
    dialect = "postgres"

    def __init__(self, dsn, schema: str = "public"):
        self.dsn = dsn
        self._schema = schema
        self.queries = []
        self.unlocked = []

    def query(self, sql: str, params=None):
        self.queries.append(sql)
        if "pg_try_advisory_lock" in sql:
            return [(True,)]
        if "pg_advisory_unlock" in sql:
            self.unlocked.append(sql)
            return [(True,)]
        if "current_schema" in sql:
            return [(self._schema,)]
        return []


def test_x01_pg_advisory_lock_blocks_same_db_and_schema():
    src = _AdvisorySource(SourceDsn(host="localhost", port=5432, database="app"), same_db=True, schema="public")
    tgt = _AdvisoryTarget(TargetDsn(host="127.0.0.1", port=5432, dbname="app"), schema="public")
    with pytest.raises(ConfigError, match="same PostgreSQL database"):
        assert_distinct_source_and_target(src, tgt)
    assert len(tgt.unlocked) == 1
    assert len(src.unlocked) == 0


def test_x01_pg_advisory_lock_allows_different_schemas_same_db():
    src = _AdvisorySource(SourceDsn(host="localhost", port=5432, database="app"), same_db=True, schema="src_s")
    tgt = _AdvisoryTarget(TargetDsn(host="127.0.0.1", port=5432, dbname="app"), schema="tgt_s")
    assert_distinct_source_and_target(src, tgt)
    assert len(tgt.unlocked) == 1


def test_x01_pg_advisory_lock_allows_different_dbs():
    src = _AdvisorySource(SourceDsn(host="localhost", port=5432, database="app1"), same_db=False)
    tgt = _AdvisoryTarget(TargetDsn(host="localhost", port=5432, dbname="app2"))
    assert_distinct_source_and_target(src, tgt)
    assert len(tgt.unlocked) == 1
    assert len(src.unlocked) == 1


def test_x01_pg_allows_sandbox_branch_on_same_db():
    src = _AdvisorySource(SourceDsn(host="localhost", port=5432, database="app"), same_db=True)
    tgt = _AdvisoryTarget(TargetDsn(host="localhost", port=5432, dbname="app", branch="rehearsal"))
    assert_distinct_source_and_target(src, tgt)
    assert tgt.queries == []  # branch is isolated


class _MySQLSource:
    dialect = SourceDialect.MYSQL

    def __init__(self, dsn, same_server: bool, db: str):
        self.dsn = dsn
        self._same_server = same_server
        self._db = db

    def _q1(self, sql: str):
        if "IS_USED_LOCK" in sql:
            return (42,) if self._same_server else (None,)
        if "DATABASE()" in sql:
            return (self._db,)
        return None


class _MySQLTarget:
    dialect = "mysql"

    def __init__(self, dsn, db: str):
        self.dsn = dsn
        self._db = db
        self.released = False

    def query(self, sql: str, params=None):
        if "GET_LOCK" in sql:
            return [(1,)]
        if "RELEASE_LOCK" in sql:
            self.released = True
            return [(1,)]
        if "DATABASE()" in sql:
            return [(self._db,)]
        return []


def test_x01_mysql_blocks_same_server_and_db():
    src = _MySQLSource(SourceDsn(host="localhost", port=3306, database="shop"), same_server=True, db="shop")
    tgt = _MySQLTarget(TargetDsn(host="127.0.0.1", port=3306, dbname="shop"), db="shop")
    with pytest.raises(ConfigError, match="same MySQL database"):
        assert_distinct_source_and_target(src, tgt)
    assert tgt.released is True


def test_x01_mysql_allows_different_db_on_same_server():
    src = _MySQLSource(SourceDsn(host="localhost", port=3306, database="shop_a"), same_server=True, db="shop_a")
    tgt = _MySQLTarget(TargetDsn(host="127.0.0.1", port=3306, dbname="shop_b"), db="shop_b")
    assert_distinct_source_and_target(src, tgt)
    assert tgt.released is True


def test_x01_sqlite_and_nano_realpath_check(tmp_path):
    db = tmp_path / "data.db"
    db.write_text("", encoding="utf-8")
    link = tmp_path / "alias.db"
    os.symlink(db, link)

    src = types.SimpleNamespace(dialect=SourceDialect.SQLITE, dsn=SourceDsn(host="local", port=0, database=str(db)))
    tgt = types.SimpleNamespace(dialect="sqlite", dsn=TargetDsn(host="local", port=0, dbname=str(link)))
    with pytest.raises(ConfigError, match="same database file/path"):
        assert_distinct_source_and_target(src, tgt)

    # Pure-config check catches localhost vs 127.0.0.1 PG same DB
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.POSTGRESQL, host="localhost", port=5432, database="app", schema="public"),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG, host="127.0.0.1", port=5432, dbname="app"),
    )
    with pytest.raises(ConfigError, match="same PostgreSQL database"):
        assert_distinct_config_targets(cfg)


def test_x01_clone_refuses_same_db_before_drop(tmp_path, monkeypatch):
    from any2heliosdb.config import store

    db = tmp_path / "same.db"
    db.write_text("", encoding="utf-8")
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.SQLITE, host="local", port=0, database=str(db)),
        target=TargetConfig(driver=TargetDriverKind.NANO_EMBEDDED, host="local", port=0, dbname=str(db)),
    )

    class _Src:
        dialect = SourceDialect.SQLITE
        dsn = cfg.source.to_dsn()
        def connect(self): pass
        def close(self): pass
        def introspect_schema(self, schema=None): raise AssertionError("must fail before introspect/drop")

    class _Tgt:
        dialect = "postgres"
        dsn = cfg.target.to_dsn()
        capabilities = CapabilityMatrix(edition=Edition.NANO, copy_from_stdin=False)
        def connect(self): pass
        def close(self): pass
        def execute(self, sql, params=None): raise AssertionError("must not execute DDL")

    monkeypatch.setattr(store, "build_source_adapter", lambda c: _Src())
    monkeypatch.setattr(store, "build_target_driver", lambda c: _Tgt())
    with pytest.raises(ConfigError, match="same database file/path"):
        run_clone(cfg)


# --- A2H-X02: empty target check & loaded vs skipped -------------------------
def test_x02_resume_reloads_empty_target_and_distinguishes_skipped(tmp_path, monkeypatch):
    from any2heliosdb.config import store

    tbl_a = Table(name="a", schema="public", columns=[Column("id", DataType.of(DataTypeKind.INTEGER), nullable=False)], primary_key=PrimaryKey(["id"]))
    tbl_b = Table(name="b", schema="public", columns=[Column("id", DataType.of(DataTypeKind.INTEGER), nullable=False)], primary_key=PrimaryKey(["id"]))
    schema = Schema("public", tables=[tbl_a, tbl_b])

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.POSTGRESQL, host="h", port=5432, database="src"),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG, host="h2", port=5432, dbname="tgt"),
        options=Options(output_dir=str(tmp_path), parallelism=1),
    )
    mp = M.manifest_path_for(str(tmp_path))
    rid = "run_x02"

    # Seed manifest: table a loaded (5 rows), table b loaded (3 rows)
    man = Manifest(mp)
    man.start_run(rid, config_hash="")
    man.add_table(rid, "public.a", "a", total_rows_est=5)
    man.add_chunk(rid, "public.a", "a:0")
    man.set_chunk_state(rid, "public.a", "a:0", M.LOADED, rows_loaded=5)
    man.add_table(rid, "public.b", "b", total_rows_est=3)
    man.add_chunk(rid, "public.b", "b:0")
    man.set_chunk_state(rid, "public.b", "b:0", M.LOADED, rows_loaded=3)
    man.mark_plan_complete(rid, complete=True)
    man.close()

    # Fake source & target: target table `a` is EMPTY (should reload!), `b` is non-empty (skip!)
    loaded_tables = []

    class _Src:
        def connect(self): pass
        def close(self): pass
        def capture_snapshot(self): return None
        def use_snapshot(self, tok): pass
        def exact_row_count(self, t): return 5 if t.name == "a" else 3
        def numeric_pk_bounds(self, t, col): return None
        def stream_rows(self, t, cols, where=None, arraysize=1000):
            return iter([(i,) for i in range(5 if t.name == "a" else 3)])

    class _Tgt:
        dialect = "postgres"
        def connect(self): pass
        def close(self): pass
        def query(self, sql, params=None):
            if "FROM b " in sql:
                return [(1,)]
            return []  # table `a` is empty!
        def load_range(self, tname, cols, rows, where=None, use_copy=True):
            data = list(rows)
            loaded_tables.append((tname, len(data)))
            return len(data)

    monkeypatch.setattr(store, "build_source_adapter", lambda c: _Src())
    monkeypatch.setattr(store, "build_target_driver", lambda c: _Tgt())

    loader = ResumableLoader(cfg, schema, mp, rid, parallelism=1, fresh=False)
    # Match config hash so resume does not trigger drift reset
    m2 = Manifest(mp)
    m2.start_run(rid, config_hash=loader._config_hash())
    m2.close()

    ls = loader.run()
    assert loaded_tables == [("a", 5)]
    assert ls.rows_loaded_this_run == {"public.a": 5}
    assert ls.rows_skipped == {"public.b": 3}
    assert ls.total_rows_loaded == 5
    assert ls.total_rows_skipped == 3
    assert ls.rows == {"public.a": 5, "public.b": 3}
    assert any("empty" in w and "a" in w for w in ls.warnings)


# --- A2H-61 & A2H-X31: strict config validation, bools, 0600 atomic write ----
def test_61_unknown_section_and_key_suggest_close_match(tmp_path):
    bad_key = tmp_path / "typo.toml"
    bad_key.write_text("[options]\ndrop_exising = false\n", encoding="utf-8")
    with pytest.raises(ConfigError) as ei:
        load_config(str(bad_key))
    assert "drop_exising" in str(ei.value)
    assert "options" in str(ei.value)
    assert "drop_existing" in str(ei.value)

    bad_sec = tmp_path / "sec.toml"
    bad_sec.write_text("[optinos]\noutput_dir = './out'\n", encoding="utf-8")
    with pytest.raises(ConfigError) as ei2:
        load_config(str(bad_sec))
    assert "optinos" in str(ei2.value)
    assert "options" in str(ei2.value)


def test_61_free_form_sections_allowed(tmp_path):
    p = tmp_path / "free.toml"
    p.write_text(
        "[source]\ndialect = 'postgresql'\n"
        "[data_type]\nMY_CUSTOM = 'TEXT'\n"
        "[modify_type]\n\"users.bio\" = 'VARCHAR(500)'\n"
        "[mask]\n\"users.email\" = 'email'\n"
        "[capability]\ncustom_note = 'ok'\n",
        encoding="utf-8",
    )
    cfg = load_config(str(p))
    assert cfg.options.drop_existing is False  # default since v1.7.1
    assert cfg.data_type["MY_CUSTOM"] == "TEXT"
    assert cfg.mask["users.email"] == "email"


def test_x31_rejects_non_bool_strings_and_ints(tmp_path):
    for raw in ('"false"', '"true"', "0", "1"):
        p = tmp_path / "b.toml"
        p.write_text(f"[options]\ndrop_existing = {raw}\n", encoding="utf-8")
        with pytest.raises(ConfigError, match="drop_existing"):
            load_config(str(p))

    p2 = tmp_path / "sharded.toml"
    p2.write_text('[proxy]\nsharded = "false"\n', encoding="utf-8")
    with pytest.raises(ConfigError, match="sharded"):
        load_config(str(p2))


def test_x31_save_config_writes_mode_0600_atomically(tmp_path):
    p = tmp_path / "secret.toml"
    cfg = ProjectConfig(source=SourceConfig(password="s3cr3t"))
    save_config(cfg, str(p))
    mode = stat.S_IMODE(p.stat().st_mode)
    assert mode == 0o600
    assert load_config(str(p)).source.password == "s3cr3t"


def test_x31_wizard_asks_before_overwriting_existing(tmp_path, monkeypatch):
    p = tmp_path / "existing.toml"
    p.write_text("original", encoding="utf-8")
    monkeypatch.setattr(wizard.Confirm, "ask", lambda *a, **k: False)
    wizard.run_wizard(str(p))
    assert p.read_text(encoding="utf-8") == "original"


def test_61_all_readme_and_docs_toml_samples_load():
    repo_root = pathlib.Path(__file__).resolve().parents[2]
    md_files = [repo_root / "README.md"] + sorted((repo_root / "docs").rglob("*.md"))
    loaded_count = 0
    for md in md_files:
        text = md.read_text(encoding="utf-8", errors="replace")
        for idx, block in enumerate(re.findall(r"```toml\s*\n(.*?)```", text, re.S)):
            with tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False, encoding="utf-8") as tf:
                tf.write(block)
                tpath = tf.name
            try:
                load_config(tpath)
                loaded_count += 1
            except ConfigError as exc:
                pytest.fail(f"TOML block {idx} in {md.relative_to(repo_root)} failed load_config: {exc}")
            finally:
                os.unlink(tpath)
    assert loaded_count >= 15


# --- A2H-X04: PostgreSQL SET row_security = off & BYPASSRLS message ----------
def test_x04_pg_connect_sets_row_security_off_and_translates_error(monkeypatch):
    executed = []

    class _FakeCur:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql):
            executed.append(sql)
            raise RuntimeError('query would be affected by row-level security policy for table "docs"')
        def fetchmany(self, n): return []

    class _FakeConn:
        prepare_threshold = 0
        def execute(self, sql):
            executed.append(sql)
        def cursor(self):
            return _FakeCur()
        def close(self): pass

    fake_psycopg = types.SimpleNamespace(connect=lambda **kw: _FakeConn())
    monkeypatch.setitem(sys.modules, "psycopg", fake_psycopg)

    adapter = PostgresAdapter(SourceDsn(host="h", port=5432, database="d", user="tenant_reader"))
    adapter.connect()
    assert "SET row_security = off" in executed

    tbl = Table(name="docs", schema="public", columns=[Column("id", DataType.of(DataTypeKind.INTEGER))])
    with pytest.raises(IntrospectionError, match="BYPASSRLS"):
        list(adapter.stream_rows(tbl, ["id"]))

    # Connect-time permission error on SET row_security = off translates cleanly
    class _DeniedConn:
        prepare_threshold = 0
        def execute(self, sql):
            err = RuntimeError("permission denied for row_security")
            err.sqlstate = "42501"  # type: ignore[attr-defined]
            raise err
        def close(self): pass

    fake_psycopg.connect = lambda **kw: _DeniedConn()
    with pytest.raises(SourceConnectionError, match="BYPASSRLS"):
        adapter.connect()


# --- A2H-X07: never DROP TYPE/DOMAIN CASCADE ---------------------------------
def test_x07_reuses_identical_enum_and_fails_on_conflicting_type_without_cascade():
    ut = UserType(name="status", kind="enum", definition="CREATE TYPE status AS ENUM ('open', 'closed')")
    tbl = Table(name="orders", schema="public", columns=[Column("id", DataType.of(DataTypeKind.INTEGER))])
    schema = Schema("public", tables=[tbl], types=[ut])

    class _Src:
        dialect = SourceDialect.POSTGRESQL
        def introspect_schema(self, s=None): return schema
        def stream_rows(self, t, cols, where=None, arraysize=1000): return iter([])

    class _Tgt:
        dialect = "postgres"
        capabilities = CapabilityMatrix(edition=Edition.POSTGRES, copy_from_stdin=False)
        def __init__(self, labels, deps=None):
            self.labels = labels
            self.deps = deps or []
            self.executed = []
        def probe_capabilities(self): return self.capabilities
        def execute(self, sql, params=None): self.executed.append(sql)
        def insert_rows(self, t, cols, rows, on_conflict_do_nothing=False): return 0
        def query(self, sql, params=None):
            if "FROM pg_catalog.pg_type" in sql:
                return [(101, "e", False, None, "")]
            if "FROM pg_catalog.pg_enum" in sql:
                return [(lb,) for lb in self.labels]
            if "FROM pg_catalog.pg_depend" in sql:
                return self.deps
            return []

    # 1. Identical enum is reused, never dropped with CASCADE
    tgt_ok = _Tgt(["open", "closed"])
    stats = migrate(_Src(), tgt_ok, drop_existing=True)
    assert stats.types == 1
    assert not any("DROP TYPE" in s or "DROP DOMAIN" in s for s in tgt_ok.executed)
    assert not any("CREATE TYPE" in s for s in tgt_ok.executed)

    # 2. Conflicting enum raises listing external dependent objects, never CASCADE
    tgt_bad = _Tgt(["open", "pending"], deps=[("public", "invoices", "state", "r")])
    with pytest.raises(Any2HeliosError) as ei:
        migrate(_Src(), tgt_bad, drop_existing=True)
    assert "public.invoices.state" in str(ei.value)
    assert not any("CASCADE" in s and ("TYPE" in s or "DOMAIN" in s) for s in tgt_bad.executed)


# --- A2H-35: a2h load does not crash on OptionInfo ---------------------------
def test_35_cli_load_invokes_run_migrate_without_optioninfo(tmp_path, monkeypatch):
    cfg_file = tmp_path / "c.toml"
    cfg_file.write_text("[source]\ndialect = 'sqlite'\n", encoding="utf-8")
    seen = {}

    def _fake_run_migrate(config, **kw):
        seen["config"] = config
        seen["kw"] = kw

    monkeypatch.setattr(cli, "_run_migrate", _fake_run_migrate)
    runner = CliRunner()
    res = runner.invoke(cli.app, ["load", "-c", str(cfg_file)])
    assert res.exit_code == 0, res.output
    assert seen["config"] == str(cfg_file)
    assert seen["kw"] == {}

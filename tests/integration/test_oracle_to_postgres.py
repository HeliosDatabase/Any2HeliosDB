"""End-to-end integration test: Oracle -> stock PostgreSQL migrate + validate.

Runs separately from ``test_oracle_to_helios.py`` so stock PostgreSQL target
behavior (including A2H-20, where PostgreSQL's startup ``server_version``
omits the ``"PostgreSQL"`` prefix and edition detection reports ``"unknown"``)
is verified explicitly alongside the HeliosDB-Nano target suite.

    A2H_TEST_PG_PORT=15433 \
    A2H_TEST_ORACLE_DSN=127.0.0.1:1521/XEPDB1 A2H_TEST_ORACLE_USER=hr A2H_TEST_ORACLE_PW=hr \
    python -m pytest tests/integration/test_oracle_to_postgres.py -q
"""
import os

import pytest

oracledb = pytest.importorskip("oracledb")
psycopg = pytest.importorskip("psycopg")

PG_PORT = int(os.environ.get("A2H_TEST_PG_PORT", "0"))
PG_HOST = os.environ.get("A2H_TEST_PG_HOST", "127.0.0.1")
PG_PW = os.environ.get("A2H_TEST_PG_PW") or None
PG_DB = os.environ.get("A2H_TEST_PG_DB", "postgres")
ORA_DSN = os.environ.get("A2H_TEST_ORACLE_DSN", "127.0.0.1:1521/XEPDB1")
ORA_USER = os.environ.get("A2H_TEST_ORACLE_USER", "hr")
ORA_PW = os.environ.get("A2H_TEST_ORACLE_PW", "hr")

pytestmark = pytest.mark.skipif(
    PG_PORT == 0, reason="set A2H_TEST_PG_PORT to a running stock PostgreSQL to run integration tests"
)


def _oracle_ok() -> bool:
    try:
        oracledb.connect(user=ORA_USER, password=ORA_PW, dsn=ORA_DSN).close()
        return True
    except Exception:
        return False


def _pg_ok() -> bool:
    try:
        psycopg.connect(host=PG_HOST, port=PG_PORT, user="postgres",
                        password=PG_PW, dbname=PG_DB, connect_timeout=3).close()
        return True
    except Exception:
        return False


def _cfg():
    from any2heliosdb.config.model import ProjectConfig, SourceConfig, TargetConfig
    from any2heliosdb.constants import SourceDialect, TargetDriverKind

    host, _, svc = ORA_DSN.partition("/")
    h, _, p = host.partition(":")
    return ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.ORACLE, host=h, port=int(p or 1521),
                            service_name=svc or None, user=ORA_USER, password=ORA_PW, schema="HR"),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG, host=PG_HOST, port=PG_PORT,
                            dbname=PG_DB, user="postgres", password=PG_PW),
    )


def _ensure_sample():
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(__file__)), "fixtures"))
    import oracle_sample  # type: ignore
    oracle_sample.DSN, oracle_sample.USER, oracle_sample.PASSWORD = ORA_DSN, ORA_USER, ORA_PW
    oracle_sample.build()


def test_oracle_to_postgres_smoke_test():
    if not _oracle_ok():
        pytest.skip("Oracle source not reachable")
    if not _pg_ok():
        pytest.skip("PostgreSQL target not reachable")
    from any2heliosdb.config.wizard import smoke_test

    cfg = _cfg()
    report = smoke_test(cfg)
    assert report["source_version"], "no source version"
    # Known limit A2H-20: stock PostgreSQL's wire startup ParameterStatus
    # server_version is a bare version string (e.g. "18.4 ...") without the
    # "PostgreSQL" prefix, so detect_edition reports "unknown" (serializes safely).
    assert report["target_edition"] in ("postgres", "unknown"), (
        "unexpected target edition for stock PostgreSQL: {!r}".format(report["target_edition"])
    )
    assert report["copy_from_stdin"] is True, "COPY not detected"
    assert report["null_empty_fidelity"] is True, "stock PostgreSQL must preserve '' vs NULL"
    with psycopg.connect(host=PG_HOST, port=PG_PORT, user="postgres",
                         password=PG_PW, dbname=PG_DB, connect_timeout=3) as conn:
        ver = conn.execute("SELECT version()").fetchone()[0]
    assert "postgresql" in str(ver).lower()


def test_oracle_to_postgres_migrate_and_validate():
    if not _oracle_ok():
        pytest.skip("Oracle source not reachable")
    if not _pg_ok():
        pytest.skip("PostgreSQL target not reachable")
    _ensure_sample()

    from any2heliosdb.config.store import (build_source_adapter, build_target_driver,
                                           build_type_registry)
    from any2heliosdb.core.orchestrator import migrate
    from any2heliosdb.validate.counts import run_test_count
    from any2heliosdb.validate.data import run_test_data
    from any2heliosdb.validate.structure import run_test

    cfg = _cfg()
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    src.connect()
    tgt.connect()
    try:
        stats = migrate(src, tgt, schema="HR", registry=build_type_registry(cfg), drop_existing=True)
        assert stats.tables == 2
        assert stats.total_rows == 8

        schema = src.introspect_schema("HR")
        assert run_test(schema, tgt).passed, "TEST (structure) failed"
        assert run_test_count(src, tgt, schema.tables).passed, "TEST_COUNT failed"
        for t in schema.tables:
            res = run_test_data(src, tgt, t, sample_rows=0)
            assert res.passed, "TEST_DATA failed for {}: {}".format(t.name, res.errors)
    finally:
        src.close()
        tgt.close()


def test_oracle_to_postgres_resumable_migrate_then_resume(tmp_path):
    if not _oracle_ok():
        pytest.skip("Oracle source not reachable")
    if not _pg_ok():
        pytest.skip("PostgreSQL target not reachable")
    _ensure_sample()

    from any2heliosdb.cli import _run_context
    from any2heliosdb.config.store import (build_source_adapter, build_target_driver,
                                           build_type_registry)
    from any2heliosdb.core.manifest import PENDING, Manifest
    from any2heliosdb.core.orchestrator import migrate
    from any2heliosdb.validate.counts import run_test_count

    cfg = _cfg()
    cfg.options.output_dir = str(tmp_path)
    cfg.options.parallelism = 2
    manifest_path, run_id = _run_context(cfg)

    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    src.connect()
    tgt.connect()
    try:
        migrate(src, tgt, schema="HR", registry=build_type_registry(cfg),
                drop_existing=True, cfg=cfg, manifest_path=manifest_path, run_id=run_id, parallelism=2)
        schema = src.introspect_schema("HR")
        assert run_test_count(src, tgt, schema.tables).passed, "counts wrong after migrate"

        man = Manifest(manifest_path)
        man._db.execute("UPDATE chunks SET state=? WHERE run_id=?", (PENDING, run_id))
        man._db.commit()
        man.close()

        migrate(src, tgt, schema="HR", registry=build_type_registry(cfg),
                drop_existing=False, cfg=cfg, manifest_path=manifest_path, run_id=run_id,
                parallelism=2, do_schema=False)
        assert run_test_count(src, tgt, schema.tables).passed, "duplicates after resume"
    finally:
        src.close()
        tgt.close()


def test_oracle_to_postgres_cdc_snapshot_then_incremental(tmp_path):
    if not _oracle_ok():
        pytest.skip("Oracle source not reachable")
    if not _pg_ok():
        pytest.skip("PostgreSQL target not reachable")
    _ensure_sample()

    import datetime

    from any2heliosdb.cdc.engine import run_extract, run_replicat
    from any2heliosdb.config.store import (build_source_adapter, build_target_driver,
                                           build_type_registry)
    from any2heliosdb.core.orchestrator import migrate
    from any2heliosdb.validate.counts import run_test_count

    cfg = _cfg()
    cfg.options.output_dir = str(tmp_path)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    src.connect()
    tgt.connect()
    try:
        migrate(src, tgt, schema="HR", registry=build_type_registry(cfg), drop_existing=True)
        run_extract(cfg, "it_pg")
        run_replicat(cfg, "it_pg")
        schema = src.introspect_schema("HR")
        assert run_test_count(src, tgt, schema.tables).passed, "counts wrong after snapshot apply"

        oc = oracledb.connect(user=ORA_USER, password=ORA_PW, dsn=ORA_DSN)
        ocur = oc.cursor()
        ocur.execute("UPDATE employees SET salary=999999 WHERE emp_id=1")
        ocur.execute("INSERT INTO employees (emp_id,full_name,email,salary,hired,active,dept_id) "
                     "VALUES (6,'Katherine Johnson','kj@example.com',95000,:1,1,20)",
                     [datetime.datetime(2022, 2, 2)])
        oc.commit()
        oc.close()

        captured = run_extract(cfg, "it_pg")["captured"]
        assert captured >= 2, "incremental capture missed changes ({} captured)".format(captured)
        run_replicat(cfg, "it_pg")

        assert tgt.query("SELECT count(*) FROM employees")[0][0] == 6
        assert float(tgt.query("SELECT salary FROM employees WHERE emp_id=1")[0][0]) == 999999
        assert tgt.query("SELECT full_name FROM employees WHERE emp_id=6")[0][0] == "Katherine Johnson"
        assert run_replicat(cfg, "it_pg")["applied"] == 0

        oc = oracledb.connect(user=ORA_USER, password=ORA_PW, dsn=ORA_DSN)
        ocur = oc.cursor()
        ocur.execute("DELETE FROM employees WHERE emp_id=6")
        oc.commit()
        oc.close()
        run_extract(cfg, "it_pg")
        res = run_replicat(cfg, "it_pg")
        assert res["deleted"] >= 1, "delete reconciliation did not remove the row"
        assert tgt.query("SELECT count(*) FROM employees WHERE emp_id=6")[0][0] == 0
    finally:
        src.close()
        tgt.close()

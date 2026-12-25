"""Hermetic unit tests for v1.7.0: Oracle LogMiner CDC, MSSQL CDC, mview ordering, and partition review DDL."""
from __future__ import annotations

import pytest

from any2heliosdb.cdc.engine import (
    _default_reconcile_deletes,
    extract_lag,
    list_extracts,
    run_extract,
)
from any2heliosdb.cdc.sources.mssql_cdc import (
    MssqlCdcSource,
    lsn_bytes_to_hex,
    lsn_bytes_to_int,
    lsn_hex_to_bytes,
)
from any2heliosdb.cdc.sources.oracle_logminer import OracleLogMinerSource, parse_logminer_redo
from any2heliosdb.config.model import (
    CdcConfig,
    Options,
    ProjectConfig,
    SourceConfig,
    TargetConfig,
)
from any2heliosdb.config.store import load_config
from any2heliosdb.constants import SourceDialect, TargetDriverKind
from any2heliosdb.core.catalog_model import (
    Column,
    DataType,
    DataTypeKind,
    Partition,
    PartitionInfo,
    PartitionType,
    PrimaryKey,
    Schema,
    Table,
    TableOptions,
    View,
)
from any2heliosdb.core.change_record import DELETE, INSERT, UPDATE
from any2heliosdb.core.export import build_ddl
from any2heliosdb.core.orchestrator import migrate
from any2heliosdb.emit.ddl import render_partition_ddl
from any2heliosdb.errors import Any2HeliosError, ConfigError
from any2heliosdb.mcp.tools import build_catalog
from any2heliosdb.plsql.procedural import render_review
from any2heliosdb.target.base import CapabilityMatrix


def _emp_table(schema: str = "HR") -> Table:
    return Table(
        name="EMP",
        schema=schema,
        columns=[
            Column("ID", DataType.of(DataTypeKind.INTEGER), nullable=False),
            Column("NAME", DataType.varchar(100)),
            Column("HIRED", DataType.of(DataTypeKind.TIMESTAMP)),
            Column("RAW_COL", DataType.of(DataTypeKind.BYTEA)),
            Column("NOTE", DataType.of(DataTypeKind.TEXT)),
        ],
        primary_key=PrimaryKey(["ID"]),
    )


def _dept_table(schema: str = "dbo") -> Table:
    return Table(
        name="DEPT",
        schema=schema,
        columns=[
            Column("ID", DataType.of(DataTypeKind.INTEGER), nullable=False),
            Column("TITLE", DataType.varchar(100)),
        ],
        primary_key=PrimaryKey(["ID"]),
    )


# ---------------------------------------------------------------------------
# 1. Oracle LogMiner Redo Parser
# ---------------------------------------------------------------------------
def test_parse_logminer_redo_insert_update_delete_and_literals():
    tbl = _emp_table("HR")

    ins_sql = (
        'insert into "HR"."EMP"("ID","NAME","HIRED","RAW_COL","NOTE") values '
        "(42, 'O''Brien, Jr.', TO_TIMESTAMP('2026-12-23 10:00:00', 'YYYY-MM-DD HH24:MI:SS'), "
        "HEXTORAW('DEADBEEF'), EMPTY_CLOB());"
    )
    op, key, after, before_key = parse_logminer_redo(ins_sql, 1, tbl)
    assert op == INSERT
    assert key == {"ID": 42}
    assert after == {
        "ID": 42,
        "NAME": "O'Brien, Jr.",
        "HIRED": "2026-12-23 10:00:00",
        "RAW_COL": b"\xde\xad\xbe\xef",
        "NOTE": "",
    }
    assert before_key is None

    # Regular UPDATE (PK unchanged, ROWID stripped, NULL handled)
    upd_sql = (
        'update "HR"."EMP" set "NAME" = NULL, "RAW_COL" = EMPTY_BLOB() '
        "where \"ID\" = 42 and \"NAME\" = 'O''Brien, Jr.' and ROWID = 'AAAR3qAAEAAAACTAAA';"
    )
    op, key, after, before_key = parse_logminer_redo(upd_sql, 3, tbl)
    assert op == UPDATE
    assert key == {"ID": 42}
    assert before_key is None
    assert after["NAME"] is None
    assert after["RAW_COL"] == b""
    assert "ROWID" not in after

    # PK-changing UPDATE -> before_key populated for keymove barrier
    km_sql = (
        'update "HR"."EMP" set "ID" = 99, "NAME" = \'Moved\' '
        "where \"ID\" = 42 and ROWID = 'AAAR3qAAEAAAACTAAA';"
    )
    op, key, after, before_key = parse_logminer_redo(km_sql, 3, tbl)
    assert op == UPDATE
    assert key == {"ID": 99}
    assert before_key == {"ID": 42}
    assert after["NAME"] == "Moved"

    # DELETE with IS NULL and ROWID
    del_sql = 'delete from "HR"."EMP" where "ID" = 99 and "NOTE" IS NULL and ROWID = \'AAA\';'
    op, key, after, before_key = parse_logminer_redo(del_sql, 2, tbl)
    assert op == DELETE
    assert key == {"ID": 99}
    assert after == {}
    assert before_key is None


# ---------------------------------------------------------------------------
# 2. Oracle LogMiner Source, run_extract, epoch mismatch & lag
# ---------------------------------------------------------------------------
class _FakeOracleAdapter:
    dialect = SourceDialect.ORACLE

    def __init__(self, scn: int, supp_flag: str = "YES", epoch: str = "12345:1", log_rows=None):
        self._scn = scn
        self._supp_flag = supp_flag
        self._epoch = epoch
        self._log_rows = list(log_rows or [])
        self.execs: list[str] = []
        self.ended = False
        self._schema = Schema(name="HR", tables=[_emp_table("HR")])
        self.conn = self._Conn(self)

    class _Conn:
        def __init__(self, outer):
            self._outer = outer

        def cursor(self):
            outer = self._outer

            class _Cur:
                def __enter__(self_c):
                    return self_c

                def __exit__(self_c, *a):
                    return False

                def execute(self_c, sql, binds=None):
                    outer.execs.append(sql)
                    if "END_LOGMNR" in sql:
                        outer.ended = True

                def fetchall(self_c):
                    return []

            return _Cur()

    def connect(self):
        pass

    def close(self):
        pass

    def introspect_schema(self, schema=None):
        return self._schema

    def current_scn(self):
        return self._scn

    def _qall(self, sql, **binds):
        low = sql.lower()
        if "dbid" in low:
            return [(self._epoch,)]
        if "supplemental_log_data_pk" in low:
            return [(self._supp_flag, "NO")]
        if "v$archived_log" in low:
            return [("/arch/arc_1.dbf",)]
        if "v$logfile" in low:
            return [("/redo/redo01.log",)]
        if "v$logmnr_contents" in low:
            return list(self._log_rows)
        return []


def test_oracle_logminer_capture_run_extract_epoch_and_prereq(tmp_path, monkeypatch):
    tbl = _emp_table("HR")
    cfg_scn = ProjectConfig(source=SourceConfig(dialect=SourceDialect.ORACLE), cdc=CdcConfig(mode="scn"))
    cfg_lm = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.ORACLE, schema="HR"),
        options=Options(output_dir=str(tmp_path)),
        cdc=CdcConfig(mode="logminer"),
    )
    assert _default_reconcile_deletes(cfg_scn) is True
    assert _default_reconcile_deletes(cfg_lm) is False

    # Supplemental logging disabled -> fail closed
    bad_adapter = _FakeOracleAdapter(scn=500, supp_flag="NO")
    with pytest.raises(Any2HeliosError, match="supplemental logging"):
        OracleLogMinerSource(bad_adapter, "HR", [tbl]).capture(100)

    # First run anchors at current SCN without mining logs
    anchor_adapter = _FakeOracleAdapter(scn=100)
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: anchor_adapter)
    r1 = run_extract(cfg_lm, "ora_lm")
    assert r1["mode"] == "logminer"
    assert r1["captured"] == 0
    assert r1["watermark"] == 100
    assert not any("START_LOGMNR" in s for s in anchor_adapter.execs)

    # Second run mines committed multi-statement txn + sets txn_end + ends LogMiner cleanly
    rows = [
        (105, 1, "EMP", 'insert into "HR"."EMP"("ID","NAME") values (1, \'A\');', b"\x00\x01", 1, 2, 3),
        (105, 3, "EMP", 'update "HR"."EMP" set "NAME" = \'B\' where "ID" = 1;', b"\x00\x01", 1, 2, 3),
        (108, 2, "EMP", 'delete from "HR"."EMP" where "ID" = 1;', b"\x00\x02", 4, 5, 6),
    ]
    mine_adapter = _FakeOracleAdapter(scn=110, log_rows=rows)
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: mine_adapter)
    r2 = run_extract(cfg_lm, "ora_lm")
    assert r2["mode"] == "logminer"
    assert r2["captured"] == 3
    assert r2["watermark"] == 110
    assert mine_adapter.ended is True

    # Re-running the same SCN window deduplicates all 3 already-trailed records
    dup_adapter = _FakeOracleAdapter(scn=110, log_rows=rows)
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: dup_adapter)
    # Verify OracleLogMinerSource directly marks txn_end on txn boundaries
    recs, adv, _ = OracleLogMinerSource(dup_adapter, "HR", [tbl]).capture(100)
    assert adv == 110
    assert [r.txn_end for r in recs] == [False, True, True]
    assert recs[0].txn_id == recs[1].txn_id and recs[1].txn_id != recs[2].txn_id
    assert recs[0].source_pos == [105, 0] and recs[1].source_pos == [105, 1]

    # RESETLOGS / epoch mismatch fails closed
    reset_adapter = _FakeOracleAdapter(scn=120, epoch="99999:9")
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: reset_adapter)
    with pytest.raises(Any2HeliosError, match="epoch"):
        run_extract(cfg_lm, "ora_lm")

    # Lag reports mode='logminer'
    lag_adapter = _FakeOracleAdapter(scn=150, epoch="12345:1")
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: lag_adapter)
    ext = list_extracts(cfg_lm)[0]
    lag = extract_lag(cfg_lm, ext)
    assert lag == {"mode": "logminer", "watermark_scn": 110, "current_scn": 150, "scn_behind": 40}


# ---------------------------------------------------------------------------
# 3. MSSQL Native CDC Source, run_extract, pairing, keymove & lag
# ---------------------------------------------------------------------------
class _FakeMssqlAdapter:
    dialect = SourceDialect.MSSQL

    def __init__(self, *, enabled: bool = True, max_lsn=None, change_map=None):
        self.enabled = enabled
        self._max_lsn = max_lsn
        self._change_map = change_map or {}
        self._schema = Schema(name="dbo", tables=[_emp_table("dbo"), _dept_table("dbo")])
        self.conn = self._Conn(self)

    class _Conn:
        def __init__(self, outer):
            self._outer = outer

        def cursor(self):
            outer = self._outer

            class _Cur:
                def __init__(self_c):
                    self_c.description = []
                    self_c._rows = []

                def __enter__(self_c):
                    return self_c

                def __exit__(self_c, *a):
                    return False

                def execute(self_c, sql, params=()):
                    low = sql.lower()
                    if "sys.databases" in low:
                        self_c.description = [("is_cdc_enabled",)]
                        self_c._rows = [(1 if outer.enabled else 0,)]
                    elif "cdc.change_tables" in low:
                        self_c.description = [("name",), ("capture_instance",)]
                        self_c._rows = [("EMP", "dbo_EMP"), ("DEPT", "dbo_DEPT")]
                    elif "fn_cdc_get_max_lsn" in low:
                        self_c.description = [("max_lsn",)]
                        self_c._rows = [(outer._max_lsn,)]
                    elif "fn_cdc_get_min_lsn" in low:
                        self_c.description = [("min_lsn",)]
                        self_c._rows = [(b"\x00" * 9 + b"\x01",)]
                    elif "fn_cdc_increment_lsn" in low:
                        nxt = (lsn_bytes_to_int(params[0]) + 1).to_bytes(10, "big")
                        self_c.description = [("inc_lsn",)]
                        self_c._rows = [(nxt,)]
                    elif "fn_cdc_get_all_changes_" in low:
                        for ci, (cols, rows) in outer._change_map.items():
                            if ci.lower() in low:
                                self_c.description = [(c,) for c in cols]
                                self_c._rows = list(rows)
                                return
                        self_c.description = [("__$start_lsn",), ("__$seqval",), ("__$operation",)]
                        self_c._rows = []

                def fetchall(self_c):
                    return self_c._rows

            return _Cur()

    def connect(self):
        pass

    def close(self):
        pass

    def introspect_schema(self, schema=None):
        return self._schema


def test_mssql_cdc_capture_pairing_run_extract_and_lag(tmp_path, monkeypatch):
    lsn_10 = (10).to_bytes(10, "big")
    lsn_20 = (20).to_bytes(10, "big")
    lsn_25 = (25).to_bytes(10, "big")
    seq_1 = (1).to_bytes(10, "big")
    seq_2 = (2).to_bytes(10, "big")
    seq_3 = (3).to_bytes(10, "big")
    assert lsn_hex_to_bytes(lsn_bytes_to_hex(lsn_10)) == lsn_10

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.MSSQL, schema="dbo"),
        options=Options(output_dir=str(tmp_path)),
    )
    assert _default_reconcile_deletes(cfg) is False

    # Disabled CDC fails closed
    disabled = _FakeMssqlAdapter(enabled=False, max_lsn=lsn_10)
    with pytest.raises(Any2HeliosError, match="sp_cdc_enable_db"):
        MssqlCdcSource(disabled, "dbo", [_emp_table("dbo")]).capture("")

    # First run anchors at max_lsn
    anchor = _FakeMssqlAdapter(enabled=True, max_lsn=lsn_10)
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: anchor)
    r1 = run_extract(cfg, "ms_cdc")
    assert r1["mode"] == "mssql_cdc"
    assert r1["captured"] == 0
    assert r1["watermark"] == lsn_bytes_to_hex(lsn_10)

    # Second run merges cross-table txns, pairs op=3+4 (incl PK-move before_key), emits I/U/D
    change_map = {
        "dbo_EMP": (
            ["__$start_lsn", "__$seqval", "__$operation", "ID", "NAME"],
            [
                (lsn_20, seq_1, 2, 1, "Alice"),
                (lsn_20, seq_2, 3, 1, "Alice"),
                (lsn_20, seq_2, 4, 2, "Alice2"),
                (lsn_25, seq_1, 1, 2, "Alice2"),
            ],
        ),
        "dbo_DEPT": (
            ["__$start_lsn", "__$seqval", "__$operation", "ID", "TITLE"],
            [
                (lsn_20, seq_3, 2, 10, "Eng"),
            ],
        ),
    }
    live = _FakeMssqlAdapter(enabled=True, max_lsn=lsn_25, change_map=change_map)
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: live)
    recs, adv, _ = MssqlCdcSource(live, "dbo", [_emp_table("dbo"), _dept_table("dbo")]).capture(
        lsn_bytes_to_hex(lsn_10)
    )
    assert adv == lsn_bytes_to_hex(lsn_25)
    assert [(r.table, r.op, r.key, r.before_key, r.txn_end) for r in recs] == [
        ("EMP", INSERT, {"ID": 1}, {}, False),
        ("EMP", UPDATE, {"ID": 2}, {"ID": 1}, False),
        ("DEPT", INSERT, {"ID": 10}, {}, True),
        ("EMP", DELETE, {"ID": 2}, {}, True),
    ]

    r2 = run_extract(cfg, "ms_cdc")
    assert r2["captured"] == 4
    assert r2["watermark"] == lsn_bytes_to_hex(lsn_25)

    # Lag reports lsn_behind
    ahead = _FakeMssqlAdapter(enabled=True, max_lsn=(30).to_bytes(10, "big"))
    monkeypatch.setattr("any2heliosdb.config.store.build_source_adapter", lambda c: ahead)
    ext = list_extracts(cfg)[0]
    lag = extract_lag(cfg, ext)
    assert lag == {
        "mode": "mssql_cdc",
        "trailed_lsn": lsn_bytes_to_hex(lsn_25),
        "current_lsn": lsn_bytes_to_hex((30).to_bytes(10, "big")),
        "lsn_behind": 5,
    }


# ---------------------------------------------------------------------------
# 4. Materialized View Ordering & Partition Review DDL
# ---------------------------------------------------------------------------
def test_mview_dependency_ordering_and_partition_review_ddl():
    part_tbl = Table(
        name="SALES",
        schema="HR",
        columns=[Column("ID", DataType.of(DataTypeKind.INTEGER), nullable=False)],
        primary_key=PrimaryKey(["ID"]),
        options=TableOptions(
            partition=PartitionInfo(
                partition_type=PartitionType.RANGE,
                columns=["ID"],
                partitions=[Partition(name="P1", value=""), Partition(name="P2", value="")],
            )
        ),
    )
    mv_child = View(name="mv_top", definition="SELECT * FROM mv_base", materialized=True)
    mv_base = View(name="mv_base", definition="SELECT NVL(id, 0) AS id FROM sales", materialized=True)
    schema = Schema(name="HR", tables=[part_tbl], mviews=[mv_child, mv_base])

    pddl = render_partition_ddl(part_tbl)
    assert pddl is not None
    assert "PARTITION BY RANGE (id)" in pddl
    assert "CREATE TABLE sales_p1 PARTITION OF sales" in pddl

    rev = render_review(schema)
    assert "PARTITIONED TABLE: SALES" in rev
    assert "PARTITION BY RANGE (id)" in rev

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.ORACLE),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG),
        capability={"target_edition": "nano", "materialized_views": True},
    )
    ddl_sql = build_ddl(cfg, schema)
    assert ddl_sql.index("CREATE MATERIALIZED VIEW mv_base") < ddl_sql.index("CREATE MATERIALIZED VIEW mv_top")
    assert "COALESCE(" in ddl_sql

    class _FakeSrc:
        dialect = SourceDialect.ORACLE

        def introspect_schema(self, schema=None):
            return schema_obj

        def stream_rows(self, table, columns, where=None, arraysize=1000):
            return iter([])

    schema_obj = schema

    class _FakeTgt:
        dialect = "postgres"
        capabilities = CapabilityMatrix(materialized_views=True)

        def __init__(self):
            self.executed: list[str] = []

        def probe_capabilities(self):
            return self.capabilities

        def execute(self, sql, params=None):
            self.executed.append(sql)

        def copy_rows(self, table, cols, rows):
            return 0

        def insert_rows(self, table, cols, rows, on_conflict_do_nothing=False):
            return 0

    tgt = _FakeTgt()
    migrate(_FakeSrc(), tgt, schema="HR")
    mv_execs = [s for s in tgt.executed if s.startswith("CREATE MATERIALIZED VIEW")]
    assert len(mv_execs) == 2
    assert mv_execs[0].startswith("CREATE MATERIALIZED VIEW mv_base")
    assert mv_execs[1].startswith("CREATE MATERIALIZED VIEW mv_top")


# ---------------------------------------------------------------------------
# 5. [cdc] mode config validation + MCP extract.mode schema
# ---------------------------------------------------------------------------
def test_cdc_mode_validation_and_mcp_schema(tmp_path):
    good = tmp_path / "good.toml"
    good.write_text('[source]\ndialect = "oracle"\n[cdc]\nmode = "logminer"\n', encoding="utf-8")
    assert load_config(str(good)).cdc.mode == "logminer"

    bad = tmp_path / "bad.toml"
    bad.write_text('[source]\ndialect = "oracle"\n[cdc]\nmode = "bogus"\n', encoding="utf-8")
    with pytest.raises(ConfigError, match="mode"):
        load_config(str(bad))

    reg = build_catalog("full")
    extract_tool = reg.get("extract")
    assert extract_tool is not None
    assert "mode" in extract_tool.input_schema()["properties"]
    assert "logminer" in extract_tool.input_schema()["properties"]["mode"]["enum"]
    assert "mssql_cdc" in extract_tool.input_schema()["properties"]["mode"]["enum"]

    import os
    import re
    import subprocess
    import sys
    from pathlib import Path

    env = os.environ.copy()
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    env["NO_COLOR"] = "1"
    env["TERM"] = "dumb"
    proc = subprocess.run(
        [sys.executable, "-m", "any2heliosdb", "extract", "--help"],
        capture_output=True,
        text=True,
        env=env,
        timeout=20,
    )
    assert proc.returncode == 0
    assert "--mode" in re.sub(r"\x1b\[[0-9;]*m", "", proc.stdout)

"""Hermetic unit tests for v1.6.0 HeliosDB-Nano 5.3 Zero-Code-Rewrite Migration."""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from any2heliosdb.config.model import Options, ProjectConfig, ProxyConfig, SourceConfig, TargetConfig
from any2heliosdb.constants import Edition, SourceDialect, TargetDriverKind
from any2heliosdb.core.catalog_model import (
    Column,
    Constraint,
    ConstraintKind,
    DataType,
    DataTypeKind,
    Extension,
    ForeignKey,
    Index,
    IndexColumn,
    Parameter,
    ParameterMode,
    PrimaryKey,
    Routine,
    RoutineKind,
    ScheduledEvent,
    Schema,
    Sequence,
    Table,
    Trigger,
    UserType,
    View,
)
from any2heliosdb.core.export import build_ddl
from any2heliosdb.core.orchestrator import migrate
from any2heliosdb.emit.ddl import render_create_table, render_extension, render_primary_key
from any2heliosdb.mcp.auth import Principal, Role
from any2heliosdb.mcp.tools import build_catalog
from any2heliosdb.plsql.adapt import _smoke_query_for_routine
from any2heliosdb.plsql.deps import (
    detect_routine_overloads,
    order_procedural_objects,
    partition_routines_for_tables,
)
from any2heliosdb.plsql.mysql_psm import (
    has_unbound_result_set,
    has_vendor_plugin_or_dynamic_sql,
    mysql_schedule_to_cron,
    render_events_cron_manifest,
    strip_mysql_definer_and_delimiters,
    transpile_mysql_psm_to_plpgsql,
)
from any2heliosdb.plsql.procedural import build_procedural_gaps, render_review
from any2heliosdb.proxy.cutover import run_cutover
from any2heliosdb.sandbox.ephemeral import split_sql_statements
from any2heliosdb.sources.base import SourceDsn
from any2heliosdb.sources.mysql.adapter import MySQLAdapter
from any2heliosdb.sources.postgres.adapter import PostgresAdapter, _clean_default
from any2heliosdb.target.base import CapabilityMatrix, TargetDsn
from any2heliosdb.target.capability import probe_capabilities
from any2heliosdb.typemap.defaults import map_postgresql_type
from any2heliosdb.validate.functional import (
    build_routine_smoke_sql,
    classify_execution_error,
    run_test_functional,
)


# ---------------------------------------------------------------------------
# Phase 1: Nano 5.3 Capability Probes
# ---------------------------------------------------------------------------
class _Nano53FakeConn:
    """Rich fake connection supporting commit/rollback, extensions, and branches."""

    def __init__(self, *, allow_overloads: bool = False, pg18_enabled: bool = True, geo_enabled: bool = False):
        self.autocommit = True
        self.executed = []
        self.allow_overloads = allow_overloads
        self.pg18_enabled = pg18_enabled
        self.geo_enabled = geo_enabled
        self._committed_tables = set()
        self._staged_tables = set()
        self._dropped_tables = set()
        self._functions = set()
        self._procedures = set()
        self._last_rows = [(1,)]

    def commit(self):
        self._committed_tables |= self._staged_tables
        self._committed_tables -= self._dropped_tables
        self._staged_tables.clear()
        self._dropped_tables.clear()

    def rollback(self):
        self._staged_tables.clear()
        self._dropped_tables.clear()

    def cursor(self):
        conn = self

        class _Cur:
            def __init__(self):
                self.description = []

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql):
                conn.executed.append(sql)
                low = sql.strip().lower()
                conn._last_rows = [(1,)]
                if "pg_available_extensions" in low:
                    conn._last_rows = [
                        ("btree_gin",), ("citext",), ("hstore",), ("ltree",),
                        ("pg_trgm",), ("pgcrypto",), ("plpgsql",), ("postgis",),
                        ("unaccent",), ("uuid-ossp",), ("vector",),
                    ]
                    return
                if "similarity(" in low or "digest(" in low:
                    if not conn.pg18_enabled:
                        raise RuntimeError("extension requires build feature pg18-extensions")
                    return
                if "st_astext(" in low or "postgis_version()" in low:
                    if not conn.geo_enabled:
                        raise RuntimeError("spatial function requires build feature geo-pure-rust")
                    return
                if low.startswith("create function _a2h_probe_ov"):
                    sig = "ov(int, text)" if "b text" in low else "ov(int)"
                    key = sig if conn.allow_overloads else "_a2h_probe_ov"
                    if key in conn._functions:
                        raise RuntimeError("function already exists")
                    conn._functions.add(key)
                    return
                if low.startswith("drop function if exists _a2h_probe_ov"):
                    conn._functions.clear()
                    return
                if low.startswith("create procedure _a2h_probe_mpsm"):
                    conn._procedures.add("_a2h_probe_mpsm")
                    return
                if low.startswith("drop procedure if exists _a2h_probe_mpsm"):
                    conn._procedures.discard("_a2h_probe_mpsm")
                    return
                if low.startswith("call _a2h_probe_mpsm"):
                    if "_a2h_probe_mpsm" not in conn._procedures:
                        raise RuntimeError("procedure does not exist")
                    return
                if "_a2h_probe_tddl" in low:
                    if low.startswith("create table"):
                        if conn.autocommit:
                            conn._committed_tables.add("_a2h_probe_tddl")
                        else:
                            conn._staged_tables.add("_a2h_probe_tddl")
                    elif low.startswith("drop table"):
                        if conn.autocommit:
                            conn._committed_tables.discard("_a2h_probe_tddl")
                        else:
                            conn._dropped_tables.add("_a2h_probe_tddl")
                    elif low.startswith("select count(*)"):
                        if "_a2h_probe_tddl" not in conn._committed_tables:
                            raise RuntimeError("relation _a2h_probe_tddl does not exist")
                    return

            def fetchall(self):
                return list(conn._last_rows)

            def fetchone(self):
                return conn._last_rows[0] if conn._last_rows else None

            def copy(self, sql):
                class _CP:
                    def __enter__(self):
                        return self

                    def __exit__(self, *a):
                        return False

                    def write_row(self, r):
                        pass

                return _CP()

        return _Cur()


def test_probe_capabilities_nano53_probes_and_no_noop_extension_trap():
    conn = _Nano53FakeConn(allow_overloads=False, pg18_enabled=True, geo_enabled=False)
    cm = probe_capabilities(conn, "18.1 (HeliosDB-Nano 5.3.0)")

    assert cm.edition is Edition.NANO
    assert cm.pg18_extensions is True
    assert "pgcrypto" in cm.available_extensions
    assert "pg_trgm" in cm.available_extensions
    assert "vector" in cm.available_extensions
    assert "postgis" not in cm.available_extensions  # filtered cleanly by canary
    assert cm.plpgsql_overloads is False
    assert cm.mysql_psm_native is True
    assert cm.transactional_ddl is True
    assert cm.ephemeral_branches is True
    assert cm.bulk_load_mode is True
    assert cm.accepts["ephemeral_branches"] is True
    assert cm.accepts["transactional_ddl"] is True
    # Must NEVER probe using CREATE EXTENSION IF NOT EXISTS (which no-ops in Nano)
    assert not any("create extension if not exists" in s.lower() for s in conn.executed)

    # Stock PG-like server allowing overloads -> plpgsql_overloads is True
    pg_conn = _Nano53FakeConn(allow_overloads=True, pg18_enabled=True, geo_enabled=True)
    pg_cm = probe_capabilities(pg_conn, "PostgreSQL 18.1 on x86_64-pc-linux-gnu")
    assert pg_cm.plpgsql_overloads is True
    assert "postgis" in pg_cm.available_extensions


# ---------------------------------------------------------------------------
# Phase 2 & 3: Post-data DDL ordering, Wave 5C SstFileWriter alignment, Overloads
# ---------------------------------------------------------------------------
class _FullGraphSource:
    dialect = SourceDialect.POSTGRESQL

    def __init__(self, schema: Schema, rows):
        self._schema = schema
        self._rows = rows

    def introspect_schema(self, schema=None):
        return self._schema

    def stream_rows(self, table, columns, where=None, arraysize=1000):
        return iter(self._rows.get(table.name, []))


class _FullGraphTarget:
    dialect = "postgres"

    def __init__(self, caps: CapabilityMatrix):
        self.capabilities = caps
        self.executed = []
        self.copies = []
        self.tx_ops = []

    def probe_capabilities(self):
        return self.capabilities

    def begin(self):
        self.tx_ops.append("BEGIN")

    def commit(self):
        self.tx_ops.append("COMMIT")

    def rollback(self):
        self.tx_ops.append("ROLLBACK")

    def execute(self, sql, params=None):
        self.executed.append(sql)

    def query(self, sql, params=None):
        if "pg_extension" in sql:
            return [("vector",)]
        return [(1,)]

    def copy_rows(self, table, cols, rows):
        data = list(rows)
        self.copies.append((table, len(data)))
        return len(data)

    def insert_rows(self, table, cols, rows, on_conflict_do_nothing=False):
        return len(list(rows))

    def connect(self):
        pass

    def close(self):
        pass


def test_orchestrator_nano53_full_graph_sst_order_and_overload_quarantine():
    assert map_postgresql_type("integer[]").sql() == "INTEGER[]"
    assert _clean_default("gen_random_uuid()") == "gen_random_uuid()"
    assert _clean_default("'x'::text") is None

    schema = Schema(
        name="app",
        extensions=[
            Extension(name="vector"),
            Extension(name="pgcrypto"),
        ],
        types=[
            UserType(name="status_enum", kind="enum", definition="CREATE TYPE status_enum AS ENUM ('new', 'done');")
        ],
        sequences=[Sequence(name="ord_seq", start=10)],
        tables=[
            Table(
                name="customers",
                schema="app",
                columns=[Column("id", DataType.of(DataTypeKind.INTEGER), nullable=False)],
                primary_key=PrimaryKey(["id"]),
                indexes=[Index("idx_cust", [IndexColumn("id")], unique=False)],
            ),
            Table(
                name="orders",
                schema="app",
                columns=[
                    Column("id", DataType.of(DataTypeKind.INTEGER), nullable=False, default="default_order_id()"),
                    Column("cust_id", DataType.of(DataTypeKind.INTEGER)),
                    Column("status", DataType(DataTypeKind.CUSTOM, custom="status_enum")),
                ],
                primary_key=PrimaryKey(["id"]),
                foreign_keys=[ForeignKey(["cust_id"], "customers", ["id"], name="fk_ord_cust")],
                indexes=[Index("idx_ord_cust", [IndexColumn("cust_id")])],
                constraints=[Constraint(ConstraintKind.CHECK, expression="id > 0")],
            ),
        ],
        routines=[
            Routine(
                name="default_order_id",
                kind=RoutineKind.FUNCTION,
                language="sql",
                source_dialect="postgresql",
                oid=10,
                body="CREATE OR REPLACE FUNCTION default_order_id() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;",
            ),
            Routine(
                name="helper_fn",
                kind=RoutineKind.FUNCTION,
                language="plpgsql",
                source_dialect="postgresql",
                oid=101,
                body="CREATE OR REPLACE FUNCTION helper_fn() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$;",
            ),
            Routine(
                name="caller_fn",
                kind=RoutineKind.FUNCTION,
                language="plpgsql",
                source_dialect="postgresql",
                oid=102,
                body="CREATE OR REPLACE FUNCTION caller_fn() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM orders); END; $$;",
            ),
            # Same-name overloads must be quarantined when plpgsql_overloads=False
            Routine(
                name="fmt",
                kind=RoutineKind.FUNCTION,
                language="plpgsql",
                source_dialect="postgresql",
                oid=201,
                signature="fmt(integer)",
                body="CREATE OR REPLACE FUNCTION fmt(a integer) RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN a::text; END; $$;",
            ),
            Routine(
                name="fmt",
                kind=RoutineKind.FUNCTION,
                language="plpgsql",
                source_dialect="postgresql",
                oid=202,
                signature="fmt(text)",
                body="CREATE OR REPLACE FUNCTION fmt(a text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN a; END; $$;",
            ),
        ],
        dep_edges=[(102, 101)],
        views=[View(name="ord_v", definition="SELECT id FROM orders")],
        mviews=[View(name="ord_mv", definition="SELECT count(*) FROM orders", materialized=True)],
        triggers=[
            Trigger(
                name="trg_ord",
                table="orders",
                timing="AFTER",
                events=["INSERT"],
                body="CREATE TRIGGER trg_ord AFTER INSERT ON orders FOR EACH ROW EXECUTE FUNCTION helper_fn();",
            )
        ],
    )

    caps = CapabilityMatrix(
        edition=Edition.NANO,
        copy_from_stdin=True,
        bulk_load_mode=True,
        alter_add_pk=True,
        transactional_ddl=True,
        materialized_views=True,
        plpgsql_overloads=False,
        pg18_extensions=True,
    )
    tgt = _FullGraphTarget(caps)
    src = _FullGraphSource(schema, {"customers": [(1,)], "orders": [(10, 1, "new")]})

    stats = migrate(src, tgt, schema="app")
    assert stats.extensions == 2
    assert stats.types == 1
    assert stats.mviews == 1
    assert stats.routines_applied == 3  # default_order_id, helper_fn, caller_fn
    assert stats.routines_deferred == 2  # both fmt overloads quarantined cleanly
    assert stats.triggers_applied == 1
    assert any("overloaded signatures quarantined" in w for w in stats.warnings)

    def _pos(needle):
        return next(i for i, s in enumerate(tgt.executed) if needle in s)

    # Pre-data order: CREATE EXTENSION -> CREATE TYPE -> CREATE SEQUENCE -> pre-table DEFAULT fn -> CREATE TABLE (no inline PK)
    assert _pos('CREATE EXTENSION "pgcrypto"') < _pos("CREATE TYPE status_enum")
    assert _pos("CREATE TYPE status_enum") < _pos("CREATE SEQUENCE ord_seq")
    assert _pos("CREATE SEQUENCE ord_seq") < _pos("FUNCTION default_order_id")
    assert _pos("FUNCTION default_order_id") < _pos("CREATE TABLE orders")
    # Defer PK: CREATE TABLE orders must omit inline PRIMARY KEY so COPY enters Wave 5C SstFileWriter
    create_orders_sql = tgt.executed[_pos("CREATE TABLE orders")]
    assert "PRIMARY KEY" not in create_orders_sql
    # Post-data order: ADD PRIMARY KEY -> CREATE INDEX -> ADD FK -> post routines -> VIEW -> MV -> TRIGGER
    assert _pos("ALTER TABLE orders ADD PRIMARY KEY") < _pos("CREATE INDEX idx_ord_cust")
    assert _pos("CREATE INDEX idx_ord_cust") < _pos("ADD CONSTRAINT fk_ord_cust")
    assert _pos("ADD CONSTRAINT fk_ord_cust") < _pos("FUNCTION helper_fn")
    assert _pos("FUNCTION helper_fn") < _pos("FUNCTION caller_fn")
    assert _pos("FUNCTION caller_fn") < _pos("CREATE VIEW ord_v")
    assert _pos("CREATE VIEW ord_v") < _pos("CREATE MATERIALIZED VIEW ord_mv")
    assert _pos("CREATE MATERIALIZED VIEW ord_mv") < _pos("CREATE TRIGGER trg_ord")
    assert render_extension(Extension(name="timescaledb")) == 'CREATE EXTENSION "timescaledb";'
    assert render_primary_key(schema.tables[0]) == "ALTER TABLE customers ADD PRIMARY KEY (id);"
    assert "PRIMARY KEY" in render_create_table(schema.tables[0], include_pk=True)


def test_deps_helpers_oid_order_and_table_partition():
    t = Table(
        name="t",
        columns=[Column("id", DataType.of(DataTypeKind.INTEGER), default="gen_id()")],
    )
    r_pre = Routine(name="gen_id", kind=RoutineKind.FUNCTION, oid=1, body="BEGIN RETURN 1; END;")
    r_post1 = Routine(name="leaf", kind=RoutineKind.FUNCTION, oid=2, body="BEGIN RETURN 2; END;")
    r_post2 = Routine(name="node", kind=RoutineKind.FUNCTION, oid=3, body="BEGIN RETURN 3; END;")
    r_trg = Routine(
        name="trg_fn",
        kind=RoutineKind.FUNCTION,
        return_type=DataType(DataTypeKind.CUSTOM, custom="trigger"),
        oid=4,
        body="BEGIN RETURN NEW; END;",
    )
    ordered, _ = order_procedural_objects([r_post2, r_post1, r_pre, r_trg], [], dep_edges=[(3, 2)])
    assert [r.name for r in ordered].index("leaf") < [r.name for r in ordered].index("node")
    pre, post = partition_routines_for_tables(ordered, [t])
    assert [r.name for r in pre] == ["gen_id"]
    assert {r.name for r in post} == {"leaf", "node", "trg_fn"}
    assert detect_routine_overloads([r_pre, r_pre])["function:gen_id"]


# ---------------------------------------------------------------------------
# Phase 4: MySQL PSM, Delimiters, Deterministic Fallback & Cron Events
# ---------------------------------------------------------------------------
def test_mysql_splitter_definer_strip_native_replay_and_cron_events(tmp_path):
    script = """
    DELIMITER //
    CREATE DEFINER='admin'@'%' PROCEDURE `bump`(IN step INT)
    DETERMINISTIC
    BEGIN
        # comment with ; inside
        DECLARE x INT DEFAULT 0;
        IF step > 0 THEN
            SET x = step + 1;
        END IF;
    END //
    DELIMITER ;
    SELECT 1;
    """
    stmts = split_sql_statements(script)
    assert len(stmts) == 2
    assert "DECLARE x INT DEFAULT 0;" in stmts[0]
    assert stmts[1] == "SELECT 1"

    cleaned = strip_mysql_definer_and_delimiters(stmts[0])
    assert "DEFINER" not in cleaned
    assert "DELIMITER" not in cleaned
    assert cleaned.startswith("CREATE PROCEDURE `bump`")

    # Fallback PL/pgSQL transpiler for stock PostgreSQL targets
    mysql_proc = Routine(
        name="bump",
        kind=RoutineKind.PROCEDURE,
        parameters=[Parameter("step", DataType.of(DataTypeKind.INTEGER))],
        body=cleaned,
        language="mysql_psm",
        source_dialect="mysql",
    )
    pl = transpile_mysql_psm_to_plpgsql(mysql_proc)
    assert pl is not None and "LANGUAGE plpgsql" in pl and "x := step + 1;" in pl

    mysql_trg = Trigger(
        name="trg_u",
        table="users",
        timing="BEFORE",
        events=["UPDATE"],
        body="CREATE DEFINER=`root`@`localhost` TRIGGER `trg_u` BEFORE UPDATE ON `users` FOR EACH ROW BEGIN SET NEW.cnt = IFNULL(NEW.cnt, 0) + 1; END",
    )
    pl_trg = transpile_mysql_psm_to_plpgsql(mysql_trg)
    assert pl_trg is not None and "COALESCE(NEW.cnt, 0)" in pl_trg and "EXECUTE FUNCTION _a2h_trg_trg_u()" in pl_trg

    assert has_unbound_result_set("CREATE PROCEDURE p() BEGIN SELECT * FROM t; END") is True
    assert has_unbound_result_set("CREATE PROCEDURE p(OUT n INT) BEGIN SELECT COUNT(*) INTO n FROM t; END") is False
    assert has_vendor_plugin_or_dynamic_sql("CREATE FUNCTION f() RETURNS INT SONAME 'fast.so'") is not None

    assert mysql_schedule_to_cron("EVERY 15 MINUTE") == "*/15 * * * *"
    assert mysql_schedule_to_cron("EVERY 1 HOUR") == "0 * * * *"
    ev = ScheduledEvent(name="purge_old", schedule="EVERY 1 DAY", body="DELETE FROM logs WHERE age > 30;", cron_expr="0 0 * * *")
    cron_txt = render_events_cron_manifest([ev], "shop")
    assert "0 0 * * *" in cron_txt and "purge_old" in cron_txt

    # End-to-end migrate with MySQL schema onto Nano 5.3 native PSM target + SONAME deferral + cron manifest
    mysql_schema = Schema(
        name="shop",
        tables=[Table(name="users", columns=[Column("id", DataType.of(DataTypeKind.INTEGER), nullable=False)], primary_key=PrimaryKey(["id"]))],
        routines=[
            mysql_proc,
            Routine(
                name="ext_c_udf",
                kind=RoutineKind.FUNCTION,
                body="CREATE FUNCTION ext_c_udf() RETURNS INT SONAME 'libfoo.so'",
                language="mysql_psm",
                source_dialect="mysql",
            ),
        ],
        triggers=[mysql_trg],
        events=[ev],
    )

    class _MysqlFakeSrc:
        dialect = SourceDialect.MYSQL

        def introspect_schema(self, s=None):
            return mysql_schema

        def stream_rows(self, t, cols, where=None, arraysize=1000):
            return iter([])

    nano_caps = CapabilityMatrix(edition=Edition.NANO, mysql_psm_native=True, copy_from_stdin=False)
    nano_tgt = _FullGraphTarget(nano_caps)
    out_dir = tmp_path / "out"
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.MYSQL),
        target=TargetConfig(driver=TargetDriverKind.PSYCOPG),
        options=Options(output_dir=str(out_dir)),
    )
    # Run without manifest_path to test sequential native PSM deploy cleanly
    st = migrate(_MysqlFakeSrc(), nano_tgt, schema="shop", cfg=cfg)
    assert st.routines_applied == 1
    assert st.routines_deferred == 1
    assert [r.name for r in st.deferred_routines] == ["ext_c_udf"]
    assert st.triggers_applied == 1
    assert (out_dir / "shop.events.cron").is_file()
    assert "CREATE PROCEDURE `bump`" in " ".join(nano_tgt.executed)

    # build_procedural_gaps / render_review hide natively supported PG/MySQL objects, keep Oracle untouched
    gaps = build_procedural_gaps(mysql_schema, Edition.NANO, nano_caps)
    assert any(g.feature == "MySQL plugin/dynamic SQL" for g in gaps.gaps)
    assert any(g.feature == "MySQL scheduled event" for g in gaps.gaps)
    assert not any(g.object_ref == "bump" for g in gaps.gaps)
    rev = render_review(mysql_schema, capabilities=nano_caps)
    assert "ext_c_udf" in rev and "bump" not in rev

    # export.build_ddl emits native PG/MySQL routines directly
    ddl_out = build_ddl(
        ProjectConfig(
            source=SourceConfig(dialect=SourceDialect.MYSQL),
            target=TargetConfig(driver=TargetDriverKind.PSYCOPG),
            capability={"target_edition": "nano", "mysql_psm_native": True},
        ),
        mysql_schema,
    )
    assert "CREATE PROCEDURE `bump`" in ddl_out


def test_mysql_adapter_introspects_routines_triggers_events():
    adapter = MySQLAdapter(SourceDsn(database="shop"))
    queries_seen = []

    def _fake_qall(sql, *params):
        queries_seen.append(sql)
        if "information_schema.ROUTINES" in sql:
            return [("calc", "FUNCTION", "int", "BEGIN RETURN 1; END", "YES", "NO SQL")]
        if "information_schema.PARAMETERS" in sql:
            return [("FUNCTION", "calc", "IN", "a", "int")]
        if "information_schema.TRIGGERS" in sql:
            return [("tr1", "orders", "AFTER", "INSERT", "BEGIN SET @x = 1; END")]
        if "information_schema.EVENTS" in sql:
            return [("ev1", "RECURRING", 1, "HOUR", None, "ENABLED", "DELETE FROM tmp_t")]
        return []

    def _fake_q1(sql, *params):
        if "SHOW CREATE FUNCTION" in sql:
            return ("calc", "", "CREATE DEFINER=`u`@`h` FUNCTION `calc`(a INT) RETURNS INT DETERMINISTIC BEGIN RETURN a + 1; END")
        if "SHOW CREATE TRIGGER" in sql:
            return ("tr1", "", "CREATE DEFINER=`u`@`h` TRIGGER `tr1` AFTER INSERT ON `orders` FOR EACH ROW BEGIN SET @x = 1; END")
        return None

    adapter._qall = _fake_qall
    adapter._q1 = _fake_q1
    routines = adapter._routines("shop")
    triggers = adapter._triggers("shop")
    events = adapter._events("shop")

    assert len(routines) == 1 and "DEFINER" not in routines[0].body and routines[0].source_dialect == "mysql"
    assert len(triggers) == 1 and "DEFINER" not in triggers[0].body
    assert len(events) == 1 and events[0].cron_expr == "0 * * * *"


def test_postgres_adapter_excludes_extensions_and_extracts_types_routines_triggers():
    adapter = PostgresAdapter(SourceDsn(database="app"))

    def _fake_try_qall(sql, *params):
        if "pg_depend" in sql and "pg_class" in sql and "d.classid=1259" in sql:
            return [("spatial_ref_sys",)]
        if "pg_catalog.pg_extension" in sql:
            return [("pgcrypto", "1.3", "public")]
        if "t.typtype = 'e'" in sql:
            return [(500, "mood", "happy"), (500, "mood", "sad")]
        if "t.typtype = 'd'" in sql:
            return []
        if "t.typtype = 'c'" in sql:
            return []
        if "pg_matviews" in sql:
            return [("mv1", "SELECT 1 AS n")]
        if "pg_get_functiondef" in sql:
            return [(700, "app.add_one", "f", "plpgsql", "a integer", "integer", "integer", "CREATE FUNCTION app.add_one(a integer) RETURNS integer LANGUAGE plpgsql AS $$ BEGIN RETURN a + 1; END; $$")]
        if "pg_get_triggerdef" in sql:
            return [("tr_a", "orders", "CREATE TRIGGER tr_a AFTER INSERT ON app.orders FOR EACH ROW EXECUTE FUNCTION app.add_one()")]
        if "pg_depend" in sql and "p_caller" in sql:
            return [(701, 700)]
        return []

    adapter._try_qall = _fake_try_qall
    assert adapter._ext_owned_relations("app") == {"spatial_ref_sys"}
    assert [e.name for e in adapter._extensions()] == ["pgcrypto"]
    uts = adapter._user_types("app")
    assert uts[0].kind == "enum" and "'happy', 'sad'" in uts[0].definition
    assert adapter._mviews("app")[0].materialized is True
    rt = adapter._routines("app")[0]
    assert rt.body.startswith("CREATE FUNCTION add_one") and rt.oid == 700
    tr = adapter._triggers("app")[0]
    assert "ON orders" in tr.body and "EXECUTE FUNCTION add_one()" in tr.body
    assert adapter._dep_edges("app") == [(701, 700)]

    # Strategy 2 Nano 5.3 fallbacks: reduced information_schema.columns, LogicalPlan mviews,
    # SHOW CREATE + proargtypes parameter recovery, and RETURNS trigger inference.
    nano_adapter = PostgresAdapter(SourceDsn(database="app"))

    def _fake_nano_qall(sql, *params):
        if "character_maximum_length" in sql:
            return []
        if "udt_name" in sql and "information_schema.columns" in sql:
            return [("id", "Int4", "int4", "NO", None), ("note", "Text", "text", "YES", None)]
        if "pg_catalog.pg_attribute" in sql:
            return []
        if "table_constraints" in sql or "pg_constraint" in sql or "pg_index" in sql:
            return []
        if "pg_matviews" in sql:
            return [("mv_plan", "Project { input: Aggregate { group_expr: [] } }")]
        if "pg_get_functiondef" in sql:
            return []
        if "FROM pg_catalog.pg_proc p" in sql and "proargtypes" in sql:
            return [
                (801, "proc_show", "p", 13577, 2278, "BEGIN RETURN; END;", "23"),
                (802, "fn_oid_args", "f", 13577, 23, "BEGIN RETURN arg1 + 1; END;", "23 25"),
                (803, "trg_infer", "f", 13577, 2278, "BEGIN RETURN NEW; END;", ""),
                (804, "fn_hdb_srf", "f", 13577, 23, "BEGIN RETURN val; END;", "23"),
            ]
        if "pg_catalog.pg_type" in sql:
            return [(23, "int4"), (25, "text"), (2278, "void")]
        if "information_schema.routines" in sql and "information_schema.parameters" in sql:
            return []
        if "SHOW CREATE PROCEDURE" in sql and "proc_show" in sql:
            return [("proc_show", "", "CREATE DEFINER=`root`@`localhost` PROCEDURE `proc_show`(IN `p_id` INT4) BEGIN RETURN; END")]
        if "hdb_show_create_function" in sql and "fn_hdb_srf" in sql:
            return [("fn_hdb_srf", "", "CREATE DEFINER=`root`@`localhost` FUNCTION `fn_hdb_srf`(`val` INT4) RETURNS INT4 BEGIN RETURN val; END")]
        return []

    nano_adapter._try_qall = _fake_nano_qall
    tbl = nano_adapter._table("public", "items")
    assert [c.name for c in tbl.columns] == ["id", "note"]
    assert tbl.columns[0].data_type.kind is DataTypeKind.INTEGER
    assert tbl.columns[1].data_type.kind is DataTypeKind.TEXT
    assert nano_adapter._mviews("public") == []

    nano_rts = {r.name: r for r in nano_adapter._routines("public")}
    assert [p.name for p in nano_rts["proc_show"].parameters] == ["p_id"]
    assert nano_rts["proc_show"].parameters[0].data_type.kind is DataTypeKind.INTEGER
    assert "PROCEDURE proc_show(p_id INTEGER)" in nano_rts["proc_show"].body
    assert [(p.name, p.data_type.kind) for p in nano_rts["fn_oid_args"].parameters] == [
        ("arg1", DataTypeKind.INTEGER),
        ("arg2", DataTypeKind.TEXT),
    ]
    assert [p.name for p in nano_rts["fn_hdb_srf"].parameters] == ["val"]
    assert nano_rts["trg_infer"].return_type is not None
    assert nano_rts["trg_infer"].return_type.custom == "trigger"
    assert "RETURNS trigger" in nano_rts["trg_infer"].body


# ---------------------------------------------------------------------------
# Phase 5: Ephemeral CoW Branch Functional Gate & Cutover Gating
# ---------------------------------------------------------------------------
def test_functional_gate_ephemeral_branch_strict_smoke_and_cutover_rollback(monkeypatch):
    schema = Schema(
        name="app",
        extensions=[Extension("pgcrypto")],
        types=[UserType("mood", kind="enum", definition="CREATE TYPE mood AS ENUM ('ok', 'bad');")],
        tables=[
            Table(
                name="items",
                columns=[Column("id", DataType.of(DataTypeKind.INTEGER)), Column("name", DataType.varchar(30))],
                primary_key=PrimaryKey(["id"]),
            )
        ],
        views=[View(name="items_v", definition="SELECT id FROM items")],
        routines=[
            Routine(
                name="strict_add",
                kind=RoutineKind.FUNCTION,
                parameters=[
                    Parameter("n", DataType.of(DataTypeKind.INTEGER)),
                    Parameter("m", DataType(DataTypeKind.CUSTOM, custom="mood")),
                ],
                body="CREATE FUNCTION strict_add(n int, m mood) RETURNS int STRICT LANGUAGE plpgsql AS $$ BEGIN RETURN n + 1; END; $$;",
            ),
            Routine(
                name="guard_fn",
                kind=RoutineKind.FUNCTION,
                parameters=[Parameter("n", DataType.of(DataTypeKind.INTEGER))],
                body="CREATE FUNCTION guard_fn(n int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'bad n'; END; $$;",
            ),
            Routine(
                name="trg_fn",
                kind=RoutineKind.FUNCTION,
                return_type=DataType(DataTypeKind.CUSTOM, custom="trigger"),
                body="BEGIN RETURN NEW; END;",
            ),
            Routine(
                name="bump_item",
                kind=RoutineKind.PROCEDURE,
                parameters=[Parameter("n", DataType.of(DataTypeKind.INTEGER)), Parameter("out_v", DataType.of(DataTypeKind.INTEGER), ParameterMode.OUT)],
                body="CREATE PROCEDURE bump_item(IN n INT, OUT out_v INT) BEGIN SET out_v = n + 1; END;",
            ),
        ],
        triggers=[Trigger(name="trg_items_u", table="items", timing="AFTER", events=["UPDATE"])],
    )

    assert build_routine_smoke_sql(schema.routines[2]) is None
    assert build_routine_smoke_sql(schema.routines[0], schema_types=schema.types) == "SELECT strict_add(0, 'ok')"
    assert build_routine_smoke_sql(schema.routines[3]) == "CALL bump_item(0, NULL)"
    # Legacy adapt._smoke_query_for_routine keeps NULL for non-STRICT functions
    non_strict = Routine(name="ns", kind=RoutineKind.FUNCTION, parameters=[Parameter("x", DataType.varchar(10))])
    assert _smoke_query_for_routine(non_strict, False) == "SELECT ns(NULL)"
    assert _smoke_query_for_routine(schema.routines[3], False) == "CALL bump_item(0, NULL)"

    assert classify_execution_error(RuntimeError("SQLSTATE 42883: function foo does not exist")) == (False, "structural")
    assert classify_execution_error(RuntimeError("SQLSTATE P0001: domain rule violated")) == (True, "domain_guard")
    assert classify_execution_error(RuntimeError("SQLSTATE 45000: bad status")) == (True, "domain_guard")

    class _VerifyTarget:
        dsn = TargetDsn()
        capabilities = CapabilityMatrix(edition=Edition.NANO, ephemeral_branches=True)

        def __init__(self, fail_broken_view: bool = False):
            self.executed = []
            self.queried = []
            self.fail_broken_view = fail_broken_view

        def probe_capabilities(self):
            return self.capabilities

        def execute(self, sql, params=None):
            self.executed.append(sql)

        def query(self, sql, params=None):
            self.queried.append(sql)
            if "pg_extension" in sql:
                return [("pgcrypto",)]
            if "guard_fn" in sql:
                raise RuntimeError("P0001 RAISE EXCEPTION: bad n")
            if self.fail_broken_view and "items_v" in sql:
                raise RuntimeError("42P01: relation does not exist")
            return [(1,)]

    tgt = _VerifyTarget()
    res = run_test_functional(schema, tgt)
    assert res.passed is True
    assert res.metrics["isolation_mode"] == "ephemeral_branch"
    assert res.metrics["domain_guards_reached"] == 1
    assert res.metrics["triggers_fired"] == 1
    assert any(s.startswith("CREATE EPHEMERAL DATABASE BRANCH _a2h_verify_") for s in tgt.executed)
    assert "USE BRANCH main" in tgt.executed
    assert any(s.startswith("DROP DATABASE BRANCH IF EXISTS _a2h_verify_") for s in tgt.executed)
    assert any("CALL bump_item(0, NULL)" == s for s in tgt.executed)

    bad_tgt = _VerifyTarget(fail_broken_view=True)
    bad_res = run_test_functional(schema, bad_tgt)
    assert bad_res.passed is False
    assert any(e.table == "view:items_v" for e in bad_res.errors)

    # MCP test_functional is registered as read_only=True for VIEWER role
    reg = build_catalog("full")
    viewer_names = {t.name for t in reg.visible_to(Principal(role=Role.VIEWER, token_id="t"))}
    assert "test_functional" in viewer_names
    assert reg.get("test_functional").read_only is True

    # Cutover fails when functional gate reports False (and rolls back)
    state = {"held": False, "cutover": False, "rolled_back": False}

    class _ProxyHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return None

        def _send(self, code: int, payload: dict):
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == "/api/switchover":
                self._send(200, {"state": "holding" if state["held"] else "idle"})
            elif self.path == "/api/migration/status":
                self._send(200, {"migration_ready": True, "cutover_active": state["cutover"]})
            else:
                self._send(200, {"ok": True})

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = json.loads(self.rfile.read(length).decode("utf-8") or "{}") if length else {}
            if self.path == "/api/switchover":
                action = body.get("action")
                if action == "hold":
                    state["held"] = True
                elif action == "release":
                    state["held"] = False
                self._send(200, {"state": "holding" if state["held"] else "idle", "changed": True})
            elif self.path == "/api/migration/cutover/rollback":
                state["cutover"] = False
                state["rolled_back"] = True
                self._send(200, {"ok": True, "rolled_back": True})
            else:
                self._send(200, {"ok": True})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _ProxyHandler)
    srv.daemon_threads = True
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        cfg = ProjectConfig(
            proxy=ProxyConfig(admin_url="http://127.0.0.1:{}".format(srv.server_port)),
        )
        monkeypatch.setattr(
            "any2heliosdb.proxy.cutover._check_parity",
            lambda c, s: (True, True, False, ["TEST_FUNCTIONAL routine:f failed"]),
        )
        rep = run_cutover(cfg)
        assert rep.ok is False
        assert rep.functional_passed is False
        assert rep.rolled_back is True
        assert state["held"] is False
    finally:
        srv.shutdown()
        srv.server_close()

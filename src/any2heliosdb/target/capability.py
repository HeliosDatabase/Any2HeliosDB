"""Runtime capability probe for a HeliosDB target.

Rather than assume what an edition supports, we *ask the live server* with a
battery of tiny, self-cleaning probes. The resulting :class:`CapabilityMatrix`
drives two things:

* the DDL emitters and PL/SQL rewrite layer only translate what this target
  cannot accept (so the ``native`` path is near-passthrough), and
* whatever the target lacks becomes a target-gap recommendation — the actionable
  backlog for HeliosDB Lite/Full/Nano.

Probes run in autocommit mode using uniquely-named throwaway objects that are
dropped before and after, so the probe is correct whether or not the target
implements transactional DDL or temp tables.
"""
from __future__ import annotations

import json
from typing import TYPE_CHECKING, FrozenSet, List, Tuple

from ..constants import Edition
from .base import CapabilityMatrix, detect_edition, supports_concurrent_writes

if TYPE_CHECKING:  # pragma: no cover - typing only
    import psycopg

_PREFIX = "_a2h_probe_"
_OBJECTS = [
    ("table", _PREFIX + "cp"),
    ("table", _PREFIX + "oc"),
    ("table", _PREFIX + "bup"),
    ("table", _PREFIX + "apk"),
    ("table", _PREFIX + "rt"),
    ("table", _PREFIX + "chk"),
    ("table", _PREFIX + "mg"),
    ("table", _PREFIX + "chld"),  # child first (FK dependency)
    ("table", _PREFIX + "par"),
    ("table", _PREFIX + "tddl"),
    ("matview", _PREFIX + "mv"),
    ("function", _PREFIX + "fn()"),
    ("function", _PREFIX + "ov(int)"),
    ("function", _PREFIX + "ov(int, text)"),
    ("function", _PREFIX + "ov"),
    ("procedure", _PREFIX + "mpsm"),
]

_PG18_EXT_FEATURE_GATED: FrozenSet[str] = frozenset({
    "pgcrypto",
    "pg_trgm",
    "fuzzystrmatch",
    "unaccent",
    "hstore",
    "ltree",
    "intarray",
})
_GEO_EXT_FEATURE_GATED: FrozenSet[str] = frozenset({"postgis", "postgis_core"})


def _drop_all(conn: "psycopg.Connection") -> None:
    stmts = {
        "table": "DROP TABLE IF EXISTS {} CASCADE",
        "matview": "DROP MATERIALIZED VIEW IF EXISTS {}",
        "function": "DROP FUNCTION IF EXISTS {}",
        "procedure": "DROP PROCEDURE IF EXISTS {}",
    }
    for kind, name in _OBJECTS:
        try:
            with conn.cursor() as c:
                c.execute(stmts[kind].format(name))
        except Exception:
            pass


def _probe_multi_statement_txn(conn: "psycopg.Connection") -> bool:
    """Live-probe whether *conn* services a multi-statement transaction atomically.

    Turns autocommit OFF, then: BEGIN implicitly, INSERT a row, ROLLBACK — the row
    must be GONE (proves rollback undoes an uncommitted write); then INSERT, COMMIT
    — the row must be PRESENT (proves commit lands). A target that silently
    autocommits (row survives the rollback) or drops committed data fails the probe
    and the replicat keeps the per-record keymove-barrier apply. Self-cleaning and
    autocommit-state-restoring; any exception -> ``False`` (fail safe, not closed:
    the fallback path is always correct, just per-record).
    """
    tbl = _PREFIX + "txn"
    prev_autocommit = conn.autocommit
    try:
        conn.autocommit = True
        with conn.cursor() as c:
            c.execute("DROP TABLE IF EXISTS {}".format(tbl))
            c.execute("CREATE TABLE {} (n int)".format(tbl))
        conn.autocommit = False
        # (1) a rolled-back write must vanish.
        with conn.cursor() as c:
            c.execute("INSERT INTO {} (n) VALUES (1)".format(tbl))
        conn.rollback()
        with conn.cursor() as c:
            c.execute("SELECT count(*) FROM {}".format(tbl))
            row = c.fetchone()
            after_rollback = row[0] if row else None
        # (2) a committed write must land.
        with conn.cursor() as c:
            c.execute("INSERT INTO {} (n) VALUES (2)".format(tbl))
        conn.commit()
        with conn.cursor() as c:
            c.execute("SELECT count(*) FROM {}".format(tbl))
            row = c.fetchone()
            after_commit = row[0] if row else None
        conn.rollback()
        return after_rollback == 0 and after_commit == 1
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return False
    finally:
        try:
            if not getattr(conn, "autocommit", True) and hasattr(conn, "rollback"):
                conn.rollback()
            conn.autocommit = True
            with conn.cursor() as c:
                c.execute("DROP TABLE IF EXISTS {}".format(tbl))
        except Exception:
            pass
        conn.autocommit = prev_autocommit


def _probe_extensions(conn: "psycopg.Connection", edition: Edition) -> Tuple[bool, List[str]]:
    """Query ``pg_available_extensions`` and verify Nano pure-Rust feature gates."""
    exts: List[str] = []
    seen = set()
    try:
        with conn.cursor() as c:
            c.execute("SELECT name FROM pg_available_extensions ORDER BY name")
            rows = c.fetchall()
        for row in rows:
            if row and isinstance(row[0], str):
                name = row[0].strip().lower()
                if name and name not in seen:
                    seen.add(name)
                    exts.append(name)
    except Exception:  # noqa: BLE001
        return False, []

    if edition is Edition.NANO and exts:
        def _scalar_ok(sql: str) -> bool:
            try:
                with conn.cursor() as c:
                    c.execute(sql)
                    c.fetchall()
                return True
            except Exception:  # noqa: BLE001
                return False

        if not (_scalar_ok("SELECT similarity('helios', 'heliosdb')") and _scalar_ok("SELECT digest('a', 'sha256')")):
            exts = [e for e in exts if e not in _PG18_EXT_FEATURE_GATED]
        if not (_scalar_ok("SELECT ST_AsText(ST_Point(0, 0))") or _scalar_ok("SELECT postgis_version()")):
            exts = [e for e in exts if e not in _GEO_EXT_FEATURE_GATED]

    has_pg18 = bool({"pgcrypto", "pg_trgm", "uuid-ossp"} <= set(exts))
    return has_pg18, exts


def _probe_plpgsql_overloads(conn: "psycopg.Connection", attempt) -> bool:
    """Probe whether distinct parameter signatures of the same function name coexist."""
    fn = _PREFIX + "ov"
    for sig in ("{}(int)".format(fn), "{}(int, text)".format(fn), fn):
        attempt("DROP FUNCTION IF EXISTS {}".format(sig))
    try:
        ok1 = attempt(
            "CREATE FUNCTION {}(a int) RETURNS int LANGUAGE plpgsql AS "
            "$$ BEGIN RETURN a + 1; END $$".format(fn)
        )
        ok2 = ok1 and attempt(
            "CREATE FUNCTION {}(a int, b text) RETURNS int LANGUAGE plpgsql AS "
            "$$ BEGIN RETURN a + 2; END $$".format(fn)
        )
        if not ok2:
            return False
        call1 = attempt("SELECT {}(1)".format(fn), fetch=True)
        call2 = attempt("SELECT {}(1, 'x')".format(fn), fetch=True)
        return bool(call1 and call2)
    finally:
        for sig in ("{}(int)".format(fn), "{}(int, text)".format(fn), fn):
            attempt("DROP FUNCTION IF EXISTS {}".format(sig))


def _probe_mysql_psm_native(attempt) -> bool:
    """Probe whether the PG-wire target compiles & executes MySQL PSM syntax natively."""
    proc = _PREFIX + "mpsm"
    attempt("DROP PROCEDURE IF EXISTS {}".format(proc))
    try:
        created = attempt(
            "CREATE PROCEDURE {}(IN x INT) DETERMINISTIC "
            "BEGIN DECLARE y INT DEFAULT 0; SET y = x + 1; END".format(proc)
        )
        if not created:
            return False
        return bool(attempt("CALL {}(1)".format(proc)))
    finally:
        attempt("DROP PROCEDURE IF EXISTS {}".format(proc))


def _probe_transactional_ddl(conn: "psycopg.Connection") -> bool:
    """Live-probe whether CREATE TABLE rolls back atomically inside a transaction."""
    if not (hasattr(conn, "commit") and hasattr(conn, "rollback")):
        return False
    tbl = _PREFIX + "tddl"
    prev_autocommit = conn.autocommit
    try:
        conn.autocommit = True
        with conn.cursor() as c:
            c.execute("DROP TABLE IF EXISTS {}".format(tbl))
        conn.autocommit = False
        with conn.cursor() as c:
            c.execute("CREATE TABLE {} (n int)".format(tbl))
        conn.rollback()
        conn.autocommit = True
        try:
            with conn.cursor() as c:
                c.execute("SELECT count(*) FROM {}".format(tbl))
                c.fetchall()
            # Table survived ROLLBACK -> DDL is NOT transactional.
            return False
        except Exception:  # noqa: BLE001
            pass
        conn.autocommit = False
        with conn.cursor() as c:
            c.execute("CREATE TABLE {} (n int)".format(tbl))
        conn.commit()
        conn.autocommit = True
        with conn.cursor() as c:
            c.execute("SELECT count(*) FROM {}".format(tbl))
            c.fetchall()
        return True
    except Exception:  # noqa: BLE001
        return False
    finally:
        try:
            if not getattr(conn, "autocommit", True) and hasattr(conn, "rollback"):
                conn.rollback()
            conn.autocommit = True
            with conn.cursor() as c:
                c.execute("DROP TABLE IF EXISTS {}".format(tbl))
        except Exception:  # noqa: BLE001
            pass
        conn.autocommit = prev_autocommit


def _probe_helios_proxy(conn: "psycopg.Connection") -> Tuple[bool, bool]:
    """Detect HeliosProxy and whether ``[sharding] enabled = true`` is active."""
    try:
        with conn.cursor() as c:
            c.execute("EXPLAIN (HELIOS, FORMAT JSON) SELECT 1")
            rows = c.fetchall()
        if not rows:
            return False, False
        raw = rows[0][0]
        payload = json.loads(raw) if isinstance(raw, str) else raw
        if isinstance(payload, list) and payload:
            payload = payload[0]
        if isinstance(payload, dict) and ("route_reason" in payload or "classification" in payload):
            return True, bool(payload.get("sharding"))
    except Exception:  # noqa: BLE001
        if not getattr(conn, "autocommit", True) and hasattr(conn, "rollback"):
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass
    return False, False


def probe_capabilities(conn: "psycopg.Connection", banner: str) -> CapabilityMatrix:
    """Probe *conn* (a psycopg connection) and return its capability matrix."""
    cm = CapabilityMatrix(raw_banner=banner)
    cm.server_version = banner
    cm.edition = detect_edition(banner)
    # Concurrent write transactions: the Apache editions (Nano/Lite) block rather
    # than error on a second concurrent writer, so probing for it would risk the
    # hang itself. Derive it from the edition (the one capability we don't probe).
    cm.concurrent_writes = supports_concurrent_writes(cm.edition, cm.server_version)

    prev_autocommit = conn.autocommit
    conn.autocommit = True

    def attempt(sql: str, fetch: bool = False) -> bool:
        try:
            with conn.cursor() as c:
                c.execute(sql)
                if fetch:
                    c.fetchall()
            return True
        except Exception:
            return False

    def copy_attempt(create_sql: str, copy_sql: str) -> bool:
        try:
            with conn.cursor() as c:
                c.execute(create_sql)
                with c.copy(copy_sql) as cp:
                    cp.write_row((1, "x"))
            return True
        except Exception:
            return False

    try:
        _drop_all(conn)

        # Scalar / system functions
        cm.has_version_function = attempt("SELECT version()", fetch=True)
        cm.gen_random_uuid = attempt("SELECT gen_random_uuid()", fetch=True)
        cm.uuidv7 = attempt("SELECT uuidv7()", fetch=True)
        cm.json_table = attempt(
            "SELECT * FROM JSON_TABLE('[{\"a\":1}]', '$[*]' COLUMNS (a int PATH '$.a')) AS jt",
            fetch=True,
        )

        # COPY FROM STDIN (text) — the bulk fast path
        cm.copy_from_stdin = copy_attempt(
            "CREATE TABLE {}cp (n int, s text)".format(_PREFIX),
            "COPY {}cp (n, s) FROM STDIN".format(_PREFIX),
        )
        if cm.copy_from_stdin:
            # Binary COPY (probed with FORMAT binary)
            try:
                with conn.cursor() as c:
                    c.execute("DROP TABLE IF EXISTS {}cp".format(_PREFIX))
                    c.execute("CREATE TABLE {}cp (n int, s text)".format(_PREFIX))
                    with c.copy("COPY {}cp (n, s) FROM STDIN WITH (FORMAT binary)".format(_PREFIX)) as cp:
                        if hasattr(cp, "set_types"):
                            cp.set_types([23, 25])
                        cp.write_row((1, "x"))
                cm.copy_binary = True
            except Exception:
                cm.copy_binary = False
        attempt("DROP TABLE IF EXISTS {}cp".format(_PREFIX))

        # ON CONFLICT upsert & batched multi-row upsert
        if attempt("CREATE TABLE {}oc (id int PRIMARY KEY)".format(_PREFIX)):
            cm.on_conflict = attempt(
                "INSERT INTO {}oc (id) VALUES (1) ON CONFLICT DO NOTHING".format(_PREFIX)
            )
        attempt("DROP TABLE IF EXISTS {}oc".format(_PREFIX))

        if cm.on_conflict and cm.edition is not Edition.LITE:
            if attempt("CREATE TABLE {}bup (id int PRIMARY KEY, v text)".format(_PREFIX)):
                cm.batch_upsert = attempt(
                    "INSERT INTO {}bup (id, v) VALUES (1, 'a'), (2, 'b') "
                    "ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v".format(_PREFIX)
                )
            attempt("DROP TABLE IF EXISTS {}bup".format(_PREFIX))

        # Post-load ADD PRIMARY KEY on populated table (Nano 5.0+)
        if attempt("CREATE TABLE {}apk (id int NOT NULL)".format(_PREFIX)):
            if attempt("INSERT INTO {}apk (id) VALUES (1)".format(_PREFIX)):
                cm.alter_add_pk = attempt("ALTER TABLE {}apk ADD PRIMARY KEY (id)".format(_PREFIX))
        attempt("DROP TABLE IF EXISTS {}apk".format(_PREFIX))

        # RETURNING
        if attempt("CREATE TABLE {}rt (id int)".format(_PREFIX)):
            cm.returning = attempt(
                "INSERT INTO {}rt (id) VALUES (1) RETURNING id".format(_PREFIX), fetch=True
            )
        attempt("DROP TABLE IF EXISTS {}rt".format(_PREFIX))

        # MERGE
        if attempt("CREATE TABLE {}mg (id int PRIMARY KEY, v int)".format(_PREFIX)):
            cm.merge = attempt(
                "MERGE INTO {0}mg t USING (SELECT 1 AS id, 1 AS v) s ON (t.id = s.id) "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)".format(_PREFIX)
            )
        attempt("DROP TABLE IF EXISTS {}mg".format(_PREFIX))

        # PL/pgSQL control flow
        plpgsql_def = (
            "CREATE FUNCTION {}fn() RETURNS int LANGUAGE plpgsql AS "
            "$$ DECLARE x int := 0; BEGIN FOR i IN 1..3 LOOP x := x + i; END LOOP; "
            "RETURN x; END $$".format(_PREFIX)
        )
        if attempt(plpgsql_def):
            cm.plpgsql_control_flow = attempt("SELECT {}fn()".format(_PREFIX), fetch=True)
        attempt("DROP FUNCTION IF EXISTS {}fn()".format(_PREFIX))

        # Materialized views
        if attempt("CREATE MATERIALIZED VIEW {}mv AS SELECT 1 AS one".format(_PREFIX)):
            cm.materialized_views = True
        attempt("DROP MATERIALIZED VIEW IF EXISTS {}mv".format(_PREFIX))

        # Expiring Copy-on-Write Database Branches (Nano 5.0+) and Ephemeral Branches (Nano 5.2+/5.3)
        if cm.edition is Edition.NANO:
            attempt("DROP DATABASE BRANCH IF EXISTS {}br".format(_PREFIX))
            try:
                cm.database_branches = attempt(
                    "CREATE DATABASE BRANCH {}br FROM main "
                    "WITH (expires_in = '60s', label = 'a2h_probe')".format(_PREFIX)
                )
            finally:
                attempt("DROP DATABASE BRANCH IF EXISTS {}br".format(_PREFIX))
            attempt("DROP DATABASE BRANCH IF EXISTS {}ebr".format(_PREFIX))
            try:
                cm.ephemeral_branches = attempt(
                    "CREATE EPHEMERAL DATABASE BRANCH {}ebr FROM main".format(_PREFIX)
                )
            finally:
                attempt("DROP DATABASE BRANCH IF EXISTS {}ebr".format(_PREFIX))

        # Nano 5.3 pure-Rust extension registry, overloads, MySQL PSM, transactional DDL & bulk_load_mode
        cm.pg18_extensions, cm.available_extensions = _probe_extensions(conn, cm.edition)
        cm.plpgsql_overloads = _probe_plpgsql_overloads(conn, attempt)
        cm.mysql_psm_native = _probe_mysql_psm_native(attempt)
        cm.transactional_ddl = _probe_transactional_ddl(conn)
        if attempt("SET bulk_load_mode = 'on'") or attempt("SET bulk_load_mode = true"):
            cm.bulk_load_mode = True
            if not attempt("RESET bulk_load_mode"):
                attempt("SET bulk_load_mode = false")

        # Multi-statement transaction atomicity: the CDC replicat's per-source-txn
        # atomic apply gates on this. A rolled-back write MUST leave no row, and a
        # committed write MUST land — probed live (the Apache editions' PG-wire
        # BEGIN/COMMIT is real, but we never assume it; a target that silently
        # autocommits or ignores ROLLBACK stays on the per-record apply path). The
        # probe self-manages autocommit internally (saves the current mode, flips it
        # off for the BEGIN/ROLLBACK/COMMIT sequence, restores it), so it is correct
        # regardless of the autocommit state at this call site.
        cm.multi_statement_txn = _probe_multi_statement_txn(conn)

        # CHECK enforcement: a violating insert must be rejected
        if attempt("CREATE TABLE {}chk (n int CHECK (n > 0))".format(_PREFIX)):
            inserted_bad = attempt("INSERT INTO {}chk (n) VALUES (-1)".format(_PREFIX))
            cm.enforces_check = not inserted_bad
        attempt("DROP TABLE IF EXISTS {}chk".format(_PREFIX))

        # FK enforcement: an orphan child insert must be rejected
        par_ok = attempt("CREATE TABLE {}par (id int PRIMARY KEY)".format(_PREFIX))
        chld_ok = attempt(
            "CREATE TABLE {0}chld (id int, pid int REFERENCES {0}par(id))".format(_PREFIX)
        )
        if par_ok and chld_ok:
            inserted_orphan = attempt(
                "INSERT INTO {}chld (id, pid) VALUES (1, 999)".format(_PREFIX)
            )
            cm.enforces_fk = not inserted_orphan
        attempt("DROP TABLE IF EXISTS {}chld CASCADE".format(_PREFIX))
        attempt("DROP TABLE IF EXISTS {}par CASCADE".format(_PREFIX))

        cm.via_proxy, cm.proxy_sharded = _probe_helios_proxy(conn)

        _drop_all(conn)
    finally:
        conn.autocommit = prev_autocommit

    cm.accepts = {
        "version": cm.has_version_function,
        "gen_random_uuid": cm.gen_random_uuid,
        "uuidv7": cm.uuidv7,
        "json_table": cm.json_table,
        "copy_from_stdin": cm.copy_from_stdin,
        "copy_binary": cm.copy_binary,
        "concurrent_writes": cm.concurrent_writes,
        "multi_statement_txn": cm.multi_statement_txn,
        "on_conflict": cm.on_conflict,
        "batch_upsert": cm.batch_upsert,
        "alter_add_pk": cm.alter_add_pk,
        "returning": cm.returning,
        "merge": cm.merge,
        "plpgsql_control_flow": cm.plpgsql_control_flow,
        "materialized_views": cm.materialized_views,
        "database_branches": cm.database_branches,
        "ephemeral_branches": cm.ephemeral_branches,
        "pg18_extensions": cm.pg18_extensions,
        "plpgsql_overloads": cm.plpgsql_overloads,
        "mysql_psm_native": cm.mysql_psm_native,
        "transactional_ddl": cm.transactional_ddl,
        "bulk_load_mode": cm.bulk_load_mode,
        "enforces_check": cm.enforces_check,
        "enforces_fk": cm.enforces_fk,
        "via_proxy": cm.via_proxy,
        "proxy_sharded": cm.proxy_sharded,
    }
    return cm

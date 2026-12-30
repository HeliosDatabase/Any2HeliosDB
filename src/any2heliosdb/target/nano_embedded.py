"""In-process embedded HeliosDB-Nano target driver (``target.driver = "nano_embedded"``).

Writes directly to a local ``.nano`` RocksDB directory (or ``:memory:``) via
``heliosdb_nano.EmbeddedDatabase`` using batched ``execute_many`` and ``flush``,
with zero TCP/PG-wire overhead. Requires ``heliosdb-nano-embedded>=5.0.1``.
"""
from __future__ import annotations

import datetime as _dt
import json
import os
import threading
import uuid as _uuid
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from ..constants import Edition
from ..core.identifiers import quote_ident, quote_table
from ..errors import TargetConnectionError
from .base import CapabilityMatrix, TargetDriver, TargetDsn, validate_branch_ident

_I64_MIN = -(1 << 63)
_I64_MAX = (1 << 63) - 1
_EMBEDDED_BATCH = 1000


class _EmbeddedShared:
    def __init__(self, db: Any) -> None:
        self.db = db
        self.lock = threading.RLock()
        self.refs = 0


# Process-wide registry of shared RocksDB writers keyed by abs(path), matching
# core.manifest so multiple workers or threads writing to the same .nano dir
# never trip RocksDB's single-writer lock.
_EMBEDDED_WRITERS: Dict[str, _EmbeddedShared] = {}
_EMBEDDED_LOCK = threading.Lock()


def _acquire_writer(path: str) -> _EmbeddedShared:
    import heliosdb_nano

    key = os.path.abspath(path)
    with _EMBEDDED_LOCK:
        shared = _EMBEDDED_WRITERS.get(key)
        if shared is None:
            parent = os.path.dirname(key)
            if parent:
                os.makedirs(parent, exist_ok=True)
            shared = _EmbeddedShared(heliosdb_nano.EmbeddedDatabase(key))
            _EMBEDDED_WRITERS[key] = shared
        shared.refs += 1
        return shared


def _release_writer(path: str) -> None:
    key = os.path.abspath(path)
    with _EMBEDDED_LOCK:
        shared = _EMBEDDED_WRITERS.get(key)
        if shared is None:
            return
        shared.refs -= 1
        if shared.refs <= 0:
            _EMBEDDED_WRITERS.pop(key, None)
            shared.db = None


def _translate_percent_s(sql: str) -> str:
    """Rewrite ``%s`` placeholders (and ``%%``) to ``$1..$n`` outside quotes."""
    out: List[str] = []
    i = 0
    n = len(sql)
    in_sq = False
    in_dq = False
    idx = 0
    while i < n:
        ch = sql[i]
        if in_sq:
            out.append(ch)
            if ch == "'":
                if i + 1 < n and sql[i + 1] == "'":
                    out.append("'")
                    i += 2
                    continue
                in_sq = False
            i += 1
            continue
        if in_dq:
            out.append(ch)
            if ch == '"':
                if i + 1 < n and sql[i + 1] == '"':
                    out.append('"')
                    i += 2
                    continue
                in_dq = False
            i += 1
            continue
        if ch == "'":
            in_sq = True
            out.append(ch)
            i += 1
            continue
        if ch == '"':
            in_dq = True
            out.append(ch)
            i += 1
            continue
        if ch == "%" and i + 1 < n:
            nxt = sql[i + 1]
            if nxt == "s":
                idx += 1
                out.append("${}".format(idx))
                i += 2
                continue
            if nxt == "%":
                out.append("%")
                i += 2
                continue
        out.append(ch)
        i += 1
    return "".join(out)


def _coerce_embedded_param(v: object) -> object:
    """Coerce Python values strictly to types accepted by Nano's PyO3 py_to_value."""
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, int):
        return v if (_I64_MIN <= v <= _I64_MAX) else str(v)
    if isinstance(v, float):
        return v
    if isinstance(v, str):
        return v
    if isinstance(v, bytes):
        return v
    if isinstance(v, memoryview):
        return v.tobytes()
    if isinstance(v, bytearray):
        return bytes(v)
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, _dt.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, (_dt.date, _dt.time)):
        return v.isoformat()
    if isinstance(v, _uuid.UUID):
        return str(v)
    if isinstance(v, (list, tuple)):
        if v and all(isinstance(x, float) for x in v):
            return list(v)
        return json.dumps(list(v))
    if isinstance(v, dict):
        return json.dumps(v)
    return str(v)


def _strip_ident(s: str) -> str:
    s = s.strip()
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        return s[1:-1].replace('""', '"')
    return s


def _split_schema_table(target_table: str) -> Tuple[Optional[str], str]:
    if "." in target_table:
        sch, tbl = target_table.split(".", 1)
        return _strip_ident(sch), _strip_ident(tbl)
    return None, _strip_ident(target_table)


class NanoEmbeddedDriver(TargetDriver):
    """In-process HeliosDB-Nano target over ``heliosdb_nano.EmbeddedDatabase``."""

    dialect = "postgres"

    def __init__(self, dsn: TargetDsn) -> None:
        super().__init__(dsn)
        self._db: Any = None
        self._shared: Optional[_EmbeddedShared] = None
        self._lock: threading.RLock = threading.RLock()
        self._path: str = (dsn.dbname or "./helios.nano").strip() or "./helios.nano"
        self._in_txn: bool = False

    def connect(self) -> None:
        try:
            import heliosdb_nano
        except ImportError as e:
            raise TargetConnectionError(
                "heliosdb_nano is required for target.driver='nano_embedded' "
                "(install any2heliosdb[nano-embedded]): {}".format(e)
            ) from e
        try:
            if self._path == ":memory:":
                self._shared = None
                self._lock = threading.RLock()
                self._db = heliosdb_nano.EmbeddedDatabase.in_memory()
            else:
                self._shared = _acquire_writer(self._path)
                self._lock = self._shared.lock
                self._db = self._shared.db
            if getattr(self.dsn, "branch", None):
                branch = validate_branch_ident(self.dsn.branch or "")
                with self._lock:
                    self._db.execute("USE BRANCH {}".format(branch))
        except Exception as e:  # noqa: BLE001
            self.close()
            raise TargetConnectionError(
                "could not open embedded HeliosDB-Nano at {}: {}".format(self._path, e)
            ) from e

    def close(self) -> None:
        self._db = None
        if self._shared is not None:
            self._shared = None
            _release_writer(self._path)

    @property
    def db(self) -> Any:
        if self._db is None:
            raise TargetConnectionError("embedded Nano driver is not connected; call connect() first")
        return self._db

    def server_banner(self) -> str:
        ver = ""
        try:
            import heliosdb_nano

            ver = str(getattr(heliosdb_nano, "__version__", "") or "")
        except Exception:  # noqa: BLE001
            ver = ""
        return "HeliosDB Nano {} (embedded)".format(ver or "5.0")

    def probe_capabilities(self) -> CapabilityMatrix:
        banner = self.server_banner()
        cm = CapabilityMatrix(
            edition=Edition.NANO,
            server_version=banner,
            raw_banner=banner,
            copy_from_stdin=False,
            copy_binary=False,
            concurrent_writes=False,
            multi_statement_txn=False,
        )

        def attempt(sql: str, fetch: bool = False) -> bool:
            try:
                if fetch:
                    self.query(sql)
                else:
                    self.execute(sql)
                return True
            except Exception:  # noqa: BLE001
                return False

        prefix = "_a2h_probe_emb_"
        cm.has_version_function = attempt("SELECT version()", fetch=True)
        cm.gen_random_uuid = attempt("SELECT gen_random_uuid()", fetch=True)
        cm.uuidv7 = attempt("SELECT uuidv7()", fetch=True)
        cm.json_table = attempt(
            "SELECT * FROM JSON_TABLE('[{\"a\":1}]', '$[*]' COLUMNS (a int PATH '$.a')) AS jt",
            fetch=True,
        )

        attempt("DROP TABLE IF EXISTS {}oc".format(prefix))
        if attempt("CREATE TABLE {}oc (id int PRIMARY KEY)".format(prefix)):
            cm.on_conflict = attempt(
                "INSERT INTO {}oc (id) VALUES (1) ON CONFLICT DO NOTHING".format(prefix)
            )
        attempt("DROP TABLE IF EXISTS {}oc".format(prefix))

        attempt("DROP TABLE IF EXISTS {}bup".format(prefix))
        if cm.on_conflict and attempt("CREATE TABLE {}bup (id int PRIMARY KEY, v text)".format(prefix)):
            cm.batch_upsert = attempt(
                "INSERT INTO {}bup (id, v) VALUES (1, 'a'), (2, 'b') "
                "ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v".format(prefix)
            )
        attempt("DROP TABLE IF EXISTS {}bup".format(prefix))

        attempt("DROP TABLE IF EXISTS {}apk".format(prefix))
        if attempt("CREATE TABLE {}apk (id int NOT NULL)".format(prefix)):
            if attempt("INSERT INTO {}apk (id) VALUES (1)".format(prefix)):
                cm.alter_add_pk = attempt("ALTER TABLE {}apk ADD PRIMARY KEY (id)".format(prefix))
        attempt("DROP TABLE IF EXISTS {}apk".format(prefix))

        attempt("DROP TABLE IF EXISTS {}rt".format(prefix))
        if attempt("CREATE TABLE {}rt (id int)".format(prefix)):
            cm.returning = attempt("INSERT INTO {}rt (id) VALUES (1) RETURNING id".format(prefix), fetch=True)
        attempt("DROP TABLE IF EXISTS {}rt".format(prefix))

        attempt("DROP TABLE IF EXISTS {}chk".format(prefix))
        if attempt("CREATE TABLE {}chk (n int CHECK (n > 0))".format(prefix)):
            cm.enforces_check = not attempt("INSERT INTO {}chk (n) VALUES (-1)".format(prefix))
        attempt("DROP TABLE IF EXISTS {}chk".format(prefix))

        attempt("DROP TABLE IF EXISTS {}chld CASCADE".format(prefix))
        attempt("DROP TABLE IF EXISTS {}par CASCADE".format(prefix))
        if attempt("CREATE TABLE {}par (id int PRIMARY KEY)".format(prefix)) and attempt(
            "CREATE TABLE {0}chld (id int, pid int REFERENCES {0}par(id))".format(prefix)
        ):
            cm.enforces_fk = not attempt("INSERT INTO {}chld (id, pid) VALUES (1, 999)".format(prefix))
        attempt("DROP TABLE IF EXISTS {}chld CASCADE".format(prefix))
        attempt("DROP TABLE IF EXISTS {}par CASCADE".format(prefix))

        # Nano 5.3 feature surface probes on embedded database
        try:
            ext_rows = self.query("SELECT name FROM pg_available_extensions ORDER BY name")
            exts = [str(r[0]).strip().lower() for r in ext_rows if r and isinstance(r[0], str) and r[0].strip()]
        except Exception:  # noqa: BLE001
            exts = []
        if exts:
            if not (attempt("SELECT similarity('helios', 'heliosdb')", fetch=True) and attempt("SELECT digest('a', 'sha256')", fetch=True)):
                exts = [
                    e for e in exts
                    if e not in ("pgcrypto", "pg_trgm", "fuzzystrmatch", "unaccent", "hstore", "ltree", "intarray")
                ]
            if not (attempt("SELECT ST_AsText(ST_Point(0, 0))", fetch=True) or attempt("SELECT postgis_version()", fetch=True)):
                exts = [e for e in exts if e not in ("postgis", "postgis_core")]
        cm.available_extensions = exts
        cm.pg18_extensions = bool({"pgcrypto", "pg_trgm", "uuid-ossp"} <= set(exts))

        proc_m = prefix + "mpsm"
        attempt("DROP PROCEDURE IF EXISTS {}".format(proc_m))
        if attempt(
            "CREATE PROCEDURE {}(IN x INT) DETERMINISTIC "
            "BEGIN DECLARE y INT DEFAULT 0; SET y = x + 1; END".format(proc_m)
        ):
            cm.mysql_psm_native = attempt("CALL {}(1)".format(proc_m))
        attempt("DROP PROCEDURE IF EXISTS {}".format(proc_m))

        if attempt("SET bulk_load_mode = 'on'") or attempt("SET bulk_load_mode = true"):
            cm.bulk_load_mode = True
            if not attempt("RESET bulk_load_mode"):
                attempt("SET bulk_load_mode = false")

        # Verify real multi-statement BEGIN/ROLLBACK atomicity on the embedded DB.
        tx_tbl = prefix + "tx"
        attempt("DROP TABLE IF EXISTS {}".format(tx_tbl))
        if attempt("CREATE TABLE {} (id int PRIMARY KEY)".format(tx_tbl)):
            try:
                if attempt("BEGIN") and attempt("INSERT INTO {} (id) VALUES (1)".format(tx_tbl)):
                    attempt("ROLLBACK")
                    rows = self.query("SELECT count(*) FROM {}".format(tx_tbl))
                    if rows and int(rows[0][0]) == 0:
                        cm.multi_statement_txn = True
                else:
                    attempt("ROLLBACK")
            except Exception:  # noqa: BLE001
                attempt("ROLLBACK")
        attempt("DROP TABLE IF EXISTS {}".format(tx_tbl))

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
        }
        self.capabilities = cm
        return cm

    def _prep(self, sql: str, params: Optional[Sequence[object]]) -> Tuple[str, List[object]]:
        nsql = _translate_percent_s(sql)
        p = [_coerce_embedded_param(v) for v in params] if params else []
        return nsql, p

    def execute(self, sql: str, params: Optional[Sequence[object]] = None) -> None:
        nsql, p = self._prep(sql, params)
        with self._lock:
            if p:
                self.db.execute(nsql, p)
            else:
                self.db.execute(nsql)

    def query(self, sql: str, params: Optional[Sequence[object]] = None) -> List[Tuple]:
        nsql, p = self._prep(sql, params)
        with self._lock:
            rows = self.db.query(nsql, p) if p else self.db.query(nsql)
        out: List[Tuple] = []
        for row in rows:
            if isinstance(row, dict):
                out.append(tuple(row.values()))
            else:
                out.append(tuple(row))
        return out

    def describe_columns(self, target_table: str) -> List[str]:
        sch, tbl = _split_schema_table(target_table)
        try:
            if sch:
                rows = self.query(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE lower(table_schema) = %s AND lower(table_name) = %s "
                    "ORDER BY ordinal_position",
                    (sch.lower(), tbl.lower()),
                )
            else:
                rows = self.query(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE lower(table_name) = %s ORDER BY ordinal_position",
                    (tbl.lower(),),
                )
            if rows:
                return [str(r[0]) for r in rows]
        except Exception:  # noqa: BLE001
            pass

        qt = quote_table(target_table)
        with self._lock:
            res = self.db.query("SELECT * FROM {} LIMIT 1".format(qt))
        if res and isinstance(res[0], dict):
            return list(res[0].keys())
        return []

    def select_keys(self, target_table: str, key_cols: Sequence[str]) -> List[Tuple]:
        cols = ", ".join(quote_ident(c) for c in key_cols)
        return self.query("SELECT {} FROM {}".format(cols, quote_table(target_table)))

    def begin(self) -> None:
        with self._lock:
            try:
                self.db.execute("BEGIN")
            except Exception:  # noqa: BLE001 - older wheels / mocks without SQL txns
                pass
        self._in_txn = True

    def commit(self) -> None:
        with self._lock:
            try:
                self.db.execute("COMMIT")
            except Exception:  # noqa: BLE001
                pass
        self._in_txn = False
        self._flush()

    def rollback(self) -> None:
        with self._lock:
            try:
                self.db.execute("ROLLBACK")
            except Exception:  # noqa: BLE001
                pass
        self._in_txn = False

    def _flush(self) -> None:
        with self._lock:
            try:
                self.db.flush()
            except Exception:  # noqa: BLE001 - best-effort durability flush
                pass

    def _exec_many_batches(self, stmt: str, batches: Sequence[Sequence[object]]) -> int:
        if not batches:
            return 0
        total = 0
        with self._lock:
            has_many = hasattr(self.db, "execute_many")
            for off in range(0, len(batches), _EMBEDDED_BATCH):
                chunk = [
                    [_coerce_embedded_param(v) for v in row]
                    for row in batches[off : off + _EMBEDDED_BATCH]
                ]
                if has_many:
                    affected = self.db.execute_many(stmt, chunk)
                    total += int(affected) if isinstance(affected, int) else len(chunk)
                else:
                    for row in chunk:
                        affected = self.db.execute(stmt, row)
                        total += int(affected) if isinstance(affected, int) else 1
        return total

    def insert_rows(
        self,
        target_table: str,
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
        on_conflict_do_nothing: bool = False,
    ) -> int:
        cols = ", ".join(quote_ident(c) for c in columns)
        placeholders = ", ".join("${}".format(i + 1) for i in range(len(columns)))
        stmt = "INSERT INTO {} ({}) VALUES ({})".format(
            quote_table(target_table), cols, placeholders
        )
        if on_conflict_do_nothing:
            stmt += " ON CONFLICT DO NOTHING"
        materialized = [tuple(r) for r in rows]
        self._exec_many_batches(stmt, materialized)
        if not self._in_txn:
            self._flush()
        return len(materialized)

    def copy_rows(
        self, target_table: str, columns: Sequence[str], rows: Iterable[Sequence[object]]
    ) -> int:
        return self.insert_rows(target_table, columns, rows)

    def load_range(
        self,
        target_table: str,
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
        where: Optional[str] = None,
        use_copy: bool = True,
    ) -> int:
        qt = quote_table(target_table)
        delete = "DELETE FROM {}{}".format(qt, " WHERE {}".format(where) if where else "")
        self.execute(delete)
        return self.insert_rows(target_table, columns, rows)

    def upsert(
        self,
        target_table: str,
        key_cols: Sequence[str],
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
    ) -> int:
        columns = list(columns)
        key_set = set(key_cols)
        key_idx = [columns.index(k) for k in key_cols]
        by_key: Dict[Tuple[object, ...], Tuple[object, ...]] = {}
        for r in rows:
            t = tuple(r)
            by_key[tuple(t[i] for i in key_idx)] = t
        if not by_key:
            return 0
        qt = quote_table(target_table)
        col_list = ", ".join(quote_ident(c) for c in columns)
        placeholders = ", ".join("${}".format(i + 1) for i in range(len(columns)))
        conflict = ", ".join(quote_ident(c) for c in key_cols)
        non_key = [c for c in columns if c not in key_set]
        if non_key:
            sets = ", ".join("{0} = EXCLUDED.{0}".format(quote_ident(c)) for c in non_key)
            action = "DO UPDATE SET {}".format(sets)
        else:
            action = "DO NOTHING"
        stmt = "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) {}".format(
            qt, col_list, placeholders, conflict, action
        )
        self._exec_many_batches(stmt, list(by_key.values()))
        if not self._in_txn:
            self._flush()
        return len(by_key)

    def update_columns(
        self,
        target_table: str,
        key_cols: Sequence[str],
        set_cols: Sequence[str],
        rows: Iterable[Sequence[object]],
    ) -> int:
        set_cols = list(set_cols)
        materialized = [tuple(r) for r in rows]
        if not materialized or not set_cols:
            return 0
        qt = quote_table(target_table)
        nset = len(set_cols)
        sets = ", ".join("{} = ${}".format(quote_ident(c), i + 1) for i, c in enumerate(set_cols))
        conds = " AND ".join(
            "{} = ${}".format(quote_ident(kc), nset + i + 1) for i, kc in enumerate(key_cols)
        )
        stmt = "UPDATE {} SET {} WHERE {}".format(qt, sets, conds)
        updated = self._exec_many_batches(stmt, materialized)
        if not self._in_txn:
            self._flush()
        return max(0, updated)

    def delete_keys(
        self, target_table: str, key_cols: Sequence[str], keys: Iterable[Sequence[object]]
    ) -> int:
        materialized = [tuple(k) for k in keys]
        if not materialized:
            return 0
        qt = quote_table(target_table)
        conds = " AND ".join("{} = ${}".format(quote_ident(kc), i + 1) for i, kc in enumerate(key_cols))
        stmt = "DELETE FROM {} WHERE {}".format(qt, conds)
        deleted = self._exec_many_batches(stmt, materialized)
        if not self._in_txn:
            self._flush()
        return max(0, deleted)

    def truncate(self, target_table: str) -> None:
        self.execute("TRUNCATE TABLE {}".format(quote_table(target_table)))
        if not self._in_txn:
            self._flush()

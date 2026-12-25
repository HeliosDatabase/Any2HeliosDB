"""Portable PG-wire target driver (psycopg v3).

Works against every HeliosDB edition (Nano/Lite/Full). The tool is responsible
for translating the source dialect before handing SQL/data to this driver.
"""
from __future__ import annotations

import datetime as _dt
import json
import uuid as _uuid
from contextlib import contextmanager
from decimal import Decimal
from typing import Any, Iterable, Iterator, List, Optional, Sequence, Tuple

from ..constants import Edition
from ..core.identifiers import quote_ident, quote_table  # noqa: F401  (re-export)
from ..errors import TargetConnectionError
from ..validate.data import _pg_array_literal
from .base import CapabilityMatrix, TargetDriver, TargetDsn, validate_branch_ident
from .capability import probe_capabilities as _probe_caps

# PostgreSQL wire OIDs verified safe for psycopg binary COPY (WITH FORMAT binary).
_BINARY_SAFE_OIDS = frozenset({
    16,    # bool
    17,    # bytea
    20,    # int8
    21,    # int2
    23,    # int4
    25,    # text
    700,   # float4
    701,   # float8
    1042,  # bpchar
    1043,  # varchar
    1082,  # date
    1114,  # timestamp
    1184,  # timestamptz
    1700,  # numeric
    2950,  # uuid
})
# OIDs that must stay on text COPY even when copy_format='binary' so precision,
# JSON null vs SQL NULL, and calendar intervals are preserved verbatim (A2H-51, A2H-48).
_TEXT_ONLY_OIDS = frozenset({
    114,   # json
    3802,  # jsonb
    1186,  # interval
})
_BULK_DML_BATCH = 250


def _coerce_bool_strict(v: object) -> object:
    if isinstance(v, bool):
        return v
    if isinstance(v, (bytes, bytearray, memoryview)):
        raw = v.tobytes() if isinstance(v, memoryview) else bytes(v)
        if len(raw) == 1 and raw[0] in (0, 1):
            return bool(raw[0])
        raise ValueError(
            "cannot coerce bytes {!r} to BOOLEAN (expected single byte 0x00 or 0x01)".format(raw)
        )
    if isinstance(v, int):
        if v in (0, 1):
            return bool(v)
        raise ValueError(
            "cannot coerce integer {} to BOOLEAN (expected 0 or 1; override column to "
            "SMALLINT/INTEGER if it stores non-boolean codes)".format(v)
        )
    if isinstance(v, str):
        low = v.strip().lower()
        if low in ("t", "true", "1", "y", "yes"):
            return True
        if low in ("f", "false", "0", "n", "no"):
            return False
    return v


def _coerce_text_value(v: object, oid: int) -> object:
    """Validate/coerce one cell value for text COPY using the target column OID."""
    if v is None:
        return None
    if oid == 16:
        return _coerce_bool_strict(v)
    if oid in (25, 1042, 1043):
        if isinstance(v, (bytes, bytearray, memoryview)):
            raise ValueError(
                "refusing to coerce binary bytes to text column (oid={}); "
                "map column to BYTEA or decode explicitly".format(oid)
            )
        if isinstance(v, (list, tuple)):
            return _pg_array_literal(v)
        return v
    if oid in (114, 3802):
        if isinstance(v, (dict, list)):
            return json.dumps(v)
    return v


def _coerce_binary_value(v: object, oid: int) -> object:
    """Coerce a Python cell value to match its target column binary OID."""
    if v is None:
        return None
    if oid == 16:
        return _coerce_bool_strict(v)
    if oid == 17:
        if isinstance(v, memoryview):
            return v.tobytes()
        if isinstance(v, bytearray):
            return bytes(v)
        return v
    if oid in (20, 21, 23):
        if isinstance(v, bool):
            return int(v)
        if isinstance(v, Decimal) and v == v.to_integral_value():
            return int(v)
        if isinstance(v, float) and v.is_integer():
            return int(v)
        return v
    if oid == 1700:
        if isinstance(v, bool):
            return Decimal(int(v))
        if isinstance(v, float):
            return Decimal(str(v))
        if isinstance(v, str):
            return Decimal(v)
        return v
    if oid in (25, 1042, 1043):
        if isinstance(v, (bytes, bytearray, memoryview)):
            raise ValueError(
                "refusing to coerce binary bytes to text column (oid={}); "
                "map column to BYTEA or decode explicitly".format(oid)
            )
        if isinstance(v, (list, tuple)):
            return _pg_array_literal(v)
        if isinstance(v, str):
            return v
        return str(v)
    if oid in (114, 3802) and isinstance(v, (dict, list)):
        return json.dumps(v)
    if oid == 2950 and isinstance(v, str):
        try:
            return _uuid.UUID(v)
        except ValueError:
            return v
    if oid == 1082:
        if isinstance(v, _dt.datetime):
            return v.date()
        if isinstance(v, str):
            try:
                return _dt.date.fromisoformat(v[:10])
            except ValueError:
                return v
    if oid in (1114, 1184) and isinstance(v, str):
        try:
            return _dt.datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError:
            return v
    return v


def _coerce_binary_row(row: Tuple[object, ...], oids: List[int]) -> Tuple[object, ...]:
    return tuple(_coerce_binary_value(val, oid) for val, oid in zip(row, oids))

# Identifier quoting lives in core.identifiers so the DDL emitter, the loader,
# and the validators all share one reserved-word set and can never disagree on a
# name. quote_ident/quote_table are re-exported above for the driver's own SQL
# (load_range / copy_rows / insert_rows / upsert) and existing import sites.


def _coerce_param(v: object) -> object:
    """Coerce binary-prone Python types to a text representation before binding.

    psycopg picks the BINARY wire format for ``datetime``/``date``/``Decimal``,
    which some HeliosDB editions can't cast from a bind parameter (e.g. binary
    TIMESTAMP). Rendering them as text — which the editions already parse on the
    COPY path — keeps INSERT/upsert/delete params portable. Bytes are left as-is
    (psycopg's bytea text escaping is accepted).
    """
    if isinstance(v, _dt.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, _dt.date):
        return v.isoformat()
    if isinstance(v, Decimal):
        return str(v)
    return v


class PsycopgDriver(TargetDriver):
    """HeliosDB target over the PostgreSQL wire protocol."""

    def __init__(
        self,
        dsn: TargetDsn,
        copy_format: str = "auto",
        bulk_load_gucs: bool = True,
        proxy_sharded: Optional[bool] = None,
    ) -> None:
        super().__init__(dsn)
        fmt = (copy_format or "auto").strip().lower()
        if fmt not in ("auto", "binary", "text"):
            raise ValueError("copy_format must be 'auto', 'binary', or 'text'")
        self.copy_format = fmt
        self.bulk_load_gucs = bool(bulk_load_gucs)
        self.proxy_sharded = proxy_sharded
        self._proxy_copy_cache: dict[str, bool] = {}
        self._conn: Any = None
        # True between begin() and commit()/rollback(): the CDC replicat's
        # per-source-transaction atomic apply brackets several apply-seam calls in
        # one target transaction. While set, the apply-seam methods run their
        # statements on the open transaction instead of each opening a self-
        # committing ``conn.transaction()`` block (see _apply_scope). Byte-identical
        # behaviour when False — every pre-existing call site leaves it False.
        self._in_txn = False

    def _is_proxy_sharded(self) -> bool:
        if self.proxy_sharded is not None:
            return bool(self.proxy_sharded)
        return bool(self.capabilities.proxy_sharded)

    # --- lifecycle -------------------------------------------------------
    def connect(self) -> None:
        import psycopg  # lazy

        try:
            self._conn = psycopg.connect(autocommit=True, **self.dsn.conninfo_kwargs())
            # Disable client-side prepared statements. Once psycopg auto-prepares
            # (after prepare_threshold executes), it sends params in BINARY, whose
            # encoding is a portability minefield across PG-wire implementations
            # (e.g. binary DATE/TIMESTAMP some HeliosDB editions can't cast). COPY
            # is the bulk fast path regardless; INSERT params then travel as text.
            self._conn.prepare_threshold = None
            if getattr(self.dsn, "branch", None):
                branch = validate_branch_ident(self.dsn.branch or "")
                with self._conn.cursor() as cur:
                    cur.execute("USE BRANCH {}".format(branch))
            if getattr(self.dsn, "tenant", None):
                tenant = str(self.dsn.tenant).replace("'", "''")
                with self._conn.cursor() as cur:
                    cur.execute("SET helios.tenant = '{}'".format(tenant))
        except Exception as e:  # noqa: BLE001
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:  # noqa: BLE001
                    pass
                self._conn = None
            raise TargetConnectionError(
                "could not connect to HeliosDB at {}:{} as {}: {}".format(
                    self.dsn.host, self.dsn.port, self.dsn.user, e
                )
            ) from e

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    @property
    def conn(self):
        if self._conn is None:
            raise TargetConnectionError("driver is not connected; call connect() first")
        return self._conn

    # --- introspection ---------------------------------------------------
    def server_banner(self) -> str:
        # Robust: read the startup ParameterStatus (no query needed), so version
        # detection works even when version() is unimplemented on the target.
        banner = self.conn.info.parameter_status("server_version")
        return banner or ""

    def probe_capabilities(self) -> CapabilityMatrix:
        # Probe on a dedicated connection so its throwaway DDL/COPY can never
        # leave residue (open COPY, aborted pipeline) on the data connection.
        import psycopg  # lazy

        banner = self.server_banner()
        probe_conn = psycopg.connect(autocommit=True, **self.dsn.conninfo_kwargs())
        probe_conn.prepare_threshold = None
        try:
            self.capabilities = _probe_caps(probe_conn, banner)
        finally:
            probe_conn.close()
        return self.capabilities

    # --- statement execution --------------------------------------------
    def execute(self, sql: str, params: Optional[Sequence[object]] = None) -> None:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)

    def query(self, sql: str, params: Optional[Sequence[object]] = None) -> List[Tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())

    def ping(self) -> None:
        """Liveness probe for the CDC poison-vs-outage decision (SELECT 1)."""
        self.query("SELECT 1")

    @staticmethod
    def _exec_each(cur, stmt: str, param_sets) -> int:
        """Run ``stmt`` once per parameter set with single ``execute`` calls.

        psycopg's ``executemany`` runs in pipeline mode, which some HeliosDB
        editions cannot consume (the server drops the connection). Per-row
        ``execute`` keeps each statement on the synchronous simple/extended path.
        COPY remains the bulk fast path; this is for CDC apply and INSERT
        fallbacks, which are row-at-a-time or small-batch anyway.
        """
        n = 0
        for p in param_sets:
            cur.execute(stmt, tuple(_coerce_param(v) for v in p))
            n += 1
        return n

    def describe_columns(self, target_table: str) -> List[str]:
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM {} LIMIT 0".format(quote_table(target_table)))
            return [d.name for d in (cur.description or [])]

    def select_keys(self, target_table: str, key_cols: Sequence[str]) -> List[Tuple]:
        """Return every row's key tuple — for CDC delete reconciliation."""
        cols = ", ".join(quote_ident(c) for c in key_cols)
        with self.conn.cursor() as cur:
            cur.execute("SELECT {} FROM {}".format(cols, quote_table(target_table)))
            return [tuple(r) for r in cur.fetchall()]

    def begin(self) -> None:
        if self.conn.autocommit:
            self.conn.autocommit = False
        self._in_txn = True

    def commit(self) -> None:
        self.conn.commit()
        self._in_txn = False
        # Restore the autocommit-per-statement default the driver otherwise runs in
        # (COPY/load_range/insert_rows all rely on their own ``conn.transaction()``).
        self.conn.autocommit = True

    def rollback(self) -> None:
        self.conn.rollback()
        self._in_txn = False
        self.conn.autocommit = True

    @contextmanager
    def _apply_scope(self) -> Iterator[None]:
        """Transaction scope for one apply-seam call (upsert/update_columns/
        delete_keys). Inside an explicit replicat transaction (``begin()`` called)
        the statements join that open transaction and commit atomically at the
        replicat's ``commit()``; otherwise each call is its own autocommitting
        ``conn.transaction()`` — the pre-existing, byte-identical behaviour."""
        if self._in_txn:
            yield
        else:
            with self.conn.transaction():
                yield

    @contextmanager
    def _bulk_load_session(self) -> Iterator[None]:
        """Set best-effort Nano bulk-load session GUCs outside chunk transactions."""
        if (
            not self.bulk_load_gucs
            or not (self.capabilities.bulk_load_mode or self.capabilities.edition is Edition.NANO)
            or self._is_proxy_sharded()
            or self._in_txn
            or not getattr(self.conn, "autocommit", False)
        ):
            yield
            return
        resets: List[str] = []
        with self.conn.cursor() as cur:
            try:
                cur.execute("SET bulk_load_mode = true")
                resets.append("SET bulk_load_mode = false")
            except Exception:  # noqa: BLE001
                try:
                    cur.execute("SET bulk_load_mode = 'on'")
                    resets.append("RESET bulk_load_mode")
                except Exception:  # noqa: BLE001
                    pass
            try:
                cur.execute("SET helios.fk_validation = 'off'")
                resets.append("SET helios.fk_validation = 'on'")
            except Exception:  # noqa: BLE001
                try:
                    cur.execute("SET fk_validation = deferred")
                    resets.append("RESET fk_validation")
                except Exception:  # noqa: BLE001
                    pass
        try:
            yield
        finally:
            if resets and getattr(self.conn, "autocommit", False):
                for reset_stmt in reversed(resets):
                    try:
                        with self.conn.cursor() as cur:
                            cur.execute(reset_stmt)
                    except Exception:  # noqa: BLE001
                        if reset_stmt == "RESET bulk_load_mode":
                            try:
                                with self.conn.cursor() as cur:
                                    cur.execute("SET bulk_load_mode = false")
                            except Exception:  # noqa: BLE001
                                pass

    def _probe_copy_oids(self, cur, qt: str, cols: str, ncols: int) -> Optional[List[int]]:
        """Query target column wire OIDs for binary COPY; returns None if unavailable."""
        try:
            cur.execute("SELECT {} FROM {} LIMIT 0".format(cols, qt))
        except Exception:  # noqa: BLE001
            return None
        desc = getattr(cur, "description", None) or []
        if len(desc) != ncols:
            return None
        oids: List[int] = []
        for d in desc:
            oid = getattr(d, "type_code", None)
            if not isinstance(oid, int) or oid <= 0:
                return None
            oids.append(oid)
        return oids

    def _resolve_copy_mode(
        self, cur, qt: str, cols: str, ncols: int
    ) -> Tuple[bool, Optional[List[int]]]:
        """Choose (use_binary, oids) according to copy_format and probed capabilities."""
        if self._is_proxy_sharded():
            return False, None
        if self.copy_format == "text":
            return False, None
        if self.copy_format == "binary":
            oids = self._probe_copy_oids(cur, qt, cols, ncols)
            if oids and any(oid in _TEXT_ONLY_OIDS for oid in oids):
                return False, oids
            return True, oids
        if self.capabilities.copy_binary:
            oids = self._probe_copy_oids(cur, qt, cols, ncols)
            if oids and all(oid in _BINARY_SAFE_OIDS for oid in oids):
                return True, oids
            return False, oids
        return False, None

    def _copy_into_cursor(
        self,
        cur,
        qt: str,
        cols: str,
        ncols: int,
        rows: Iterable[Sequence[object]],
    ) -> int:
        use_binary, oids = self._resolve_copy_mode(cur, qt, cols, ncols)
        stmt = "COPY {} ({}) FROM STDIN{}".format(
            qt, cols, " WITH (FORMAT binary)" if use_binary else ""
        )
        n = 0
        with cur.copy(stmt) as cp:
            if use_binary and oids and hasattr(cp, "set_types"):
                # Map bpchar (1042) to text (25): psycopg 3 has no binary writer for
                # bpchar, and binary COPY carries no type OIDs on the wire (A2H-51).
                cp.set_types([25 if oid == 1042 else oid for oid in oids])
            for r in rows:
                t = tuple(r)
                if use_binary and oids:
                    row_t = _coerce_binary_row(t, oids)
                elif oids:
                    row_t = tuple(_coerce_text_value(val, oid) for val, oid in zip(t, oids))
                else:
                    row_t = t
                cp.write_row(row_t)
                n += 1
        return n

    def _proxy_allows_copy(self, cur, qt: str) -> bool:
        """Check via in-proxy ``EXPLAIN (HELIOS)`` if *qt* supports COPY_SPLIT.

        Under sharded HeliosProxy, ``class = "reference"`` and ``"local"`` tables
        plan ``COPY ... FROM STDIN`` as BroadcastWrite/SingleShard instead of
        CopySplit, so loading them with ``INSERT`` avoids a ``COMMAND_OK`` mismatch
        and ensures HeliosProxy broadcasts every lookup row to all shards.
        """
        if not self._is_proxy_sharded():
            return True
        cached = self._proxy_copy_cache.get(qt)
        if cached is not None:
            return cached
        try:
            cur.execute("EXPLAIN (HELIOS, FORMAT JSON) COPY {} FROM STDIN".format(qt))
            rows = cur.fetchall()
            if rows:
                raw = rows[0][0]
                payload = json.loads(raw) if isinstance(raw, str) else raw
                if isinstance(payload, list) and payload:
                    payload = payload[0]
                if isinstance(payload, dict):
                    sh = payload.get("sharding")
                    if isinstance(sh, dict):
                        allowed = str(sh.get("reason") or "") == "copy_split"
                        self._proxy_copy_cache[qt] = allowed
                        return allowed
        except Exception:  # noqa: BLE001
            pass
        return True

    @staticmethod
    def _exec_literal_inserts(
        cur,
        target_table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[object]],
        *,
        on_conflict_do_nothing: bool = False,
    ) -> int:
        """Render INSERTs as inline literal SQL (no bind params).

        Used on sharded HeliosProxy connections for reference/local broadcast
        tables so each pooled shard executes a self-contained SQL statement
        without relying on connection-local unnamed prepared statements.
        """
        from psycopg import sql

        if not rows:
            return 0
        table = sql.SQL(quote_table(target_table))
        col_list = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
        suffix = sql.SQL(" ON CONFLICT DO NOTHING") if on_conflict_do_nothing else sql.SQL("")
        n = 0
        for off in range(0, len(rows), _BULK_DML_BATCH):
            chunk = rows[off : off + _BULK_DML_BATCH]
            tuples_sql = sql.SQL(", ").join(
                sql.SQL("({})").format(
                    sql.SQL(", ").join(sql.Literal(v) for v in row)
                )
                for row in chunk
            )
            cur.execute(
                sql.SQL("INSERT INTO {} ({}) VALUES {}{}").format(
                    table, col_list, tuples_sql, suffix
                )
            )
            n += len(chunk)
        return n

    # --- bulk load -------------------------------------------------------
    def copy_rows(
        self, target_table: str, columns: Sequence[str], rows: Iterable[Sequence[object]]
    ) -> int:
        qt = quote_table(target_table)
        cols = ", ".join(quote_ident(c) for c in columns)
        # Autocommit COPY on Nano 5.3 enters the Wave 5C SstFileWriter fast path
        # without unnecessary transaction buffering overhead.
        autocommit_sst = bool(
            (self.capabilities.bulk_load_mode or self.capabilities.edition is Edition.NANO)
            and not self._is_proxy_sharded()
            and not self._in_txn
            and getattr(self.conn, "autocommit", False)
        )
        with self._bulk_load_session():
            if autocommit_sst:
                with self.conn.cursor() as cur:
                    if self._proxy_allows_copy(cur, qt):
                        return self._copy_into_cursor(cur, qt, cols, len(columns), rows)
                    return self._exec_literal_inserts(
                        cur, target_table, columns, [tuple(r) for r in rows]
                    )
            with self.conn.transaction():
                with self.conn.cursor() as cur:
                    if self._proxy_allows_copy(cur, qt):
                        return self._copy_into_cursor(cur, qt, cols, len(columns), rows)
                    return self._exec_literal_inserts(
                        cur, target_table, columns, [tuple(r) for r in rows]
                    )

    def load_range(
        self,
        target_table: str,
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
        where: Optional[str] = None,
        use_copy: bool = True,
    ) -> int:
        """Idempotently (re)load one chunk: DELETE its range then load, in a
        single transaction. Atomic so a crashed/retried chunk never duplicates,
        and one BEGIN/COMMIT avoids autocommit-then-BEGIN transaction conflicts.
        """
        qt = quote_table(target_table)
        cols = ", ".join(quote_ident(c) for c in columns)
        prefix = "/*helios:shard=all*/ " if self._is_proxy_sharded() else ""
        delete = "{}DELETE FROM {}{}".format(prefix, qt, " WHERE {}".format(where) if where else "")
        n = 0
        with self._bulk_load_session():
            with self.conn.transaction():
                with self.conn.cursor() as cur:
                    cur.execute(delete)
                    eff_copy = bool(use_copy and self._proxy_allows_copy(cur, qt))
                    if eff_copy:
                        n = self._copy_into_cursor(cur, qt, cols, len(columns), rows)
                    elif self._is_proxy_sharded():
                        n = self._exec_literal_inserts(
                            cur, target_table, columns, [tuple(r) for r in rows]
                        )
                    else:
                        placeholders = "(" + ", ".join(["%s"] * len(columns)) + ")"
                        stmt = "INSERT INTO {} ({}) VALUES {}".format(qt, cols, placeholders)
                        n = self._exec_each(cur, stmt, [tuple(r) for r in rows])
        return n

    def insert_rows(
        self,
        target_table: str,
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
        on_conflict_do_nothing: bool = False,
    ) -> int:
        cols = ", ".join(quote_ident(c) for c in columns)
        placeholders = "(" + ", ".join(["%s"] * len(columns)) + ")"
        stmt = "INSERT INTO {} ({}) VALUES {}".format(
            quote_table(target_table), cols, placeholders
        )
        if on_conflict_do_nothing:
            stmt += " ON CONFLICT DO NOTHING"
        materialized = [tuple(r) for r in rows]
        with self._bulk_load_session():
            with self.conn.transaction():
                with self.conn.cursor() as cur:
                    if self._is_proxy_sharded():
                        return self._exec_literal_inserts(
                            cur,
                            target_table,
                            columns,
                            materialized,
                            on_conflict_do_nothing=on_conflict_do_nothing,
                        )
                    self._exec_each(cur, stmt, materialized)
        return len(materialized)

    # --- CDC apply (idempotent) -----------------------------------------
    def upsert(
        self,
        target_table: str,
        key_cols: Sequence[str],
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
    ) -> int:
        """Idempotently apply full-row change records keyed by ``key_cols``.

        Implemented as ``INSERT ... ON CONFLICT (key) DO UPDATE`` rendered as
        safely-escaped **literal SQL** (psycopg.sql) rather than bind parameters.
        When ``capabilities.batch_upsert`` is true (Nano 5.0+ and stock PG),
        multiple rows are batched (up to 250 rows/statement); otherwise each row
        runs individually for historical HeliosDB-Lite portability.
        """
        from psycopg import sql

        columns = list(columns)
        key_set = set(key_cols)
        key_idx = [columns.index(k) for k in key_cols]
        by_key: dict = {}
        for r in rows:
            t = tuple(r)
            by_key[tuple(t[i] for i in key_idx)] = t
        if not by_key:
            return 0
        table = sql.SQL(quote_table(target_table))  # quote_table already escapes
        col_list = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
        conflict = sql.SQL(", ").join(sql.Identifier(c) for c in key_cols)
        non_key = [c for c in columns if c not in key_set]
        action: sql.Composable
        if non_key:
            sets = sql.SQL(", ").join(
                sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(c)) for c in non_key)
            action = sql.SQL("DO UPDATE SET {}").format(sets)
        else:
            action = sql.SQL("DO NOTHING")
        items = list(by_key.values())
        with self._apply_scope():
            with self.conn.cursor() as cur:
                if self.capabilities.batch_upsert and len(items) > 1 and not self._is_proxy_sharded():
                    for off in range(0, len(items), _BULK_DML_BATCH):
                        chunk = items[off : off + _BULK_DML_BATCH]
                        tuples_sql = sql.SQL(", ").join(
                            sql.SQL("({})").format(
                                sql.SQL(", ").join(sql.Literal(v) for v in row)
                            )
                            for row in chunk
                        )
                        cur.execute(
                            sql.SQL("INSERT INTO {} ({}) VALUES {} ON CONFLICT ({}) {}").format(
                                table, col_list, tuples_sql, conflict, action
                            )
                        )
                else:
                    for row in items:
                        vals = sql.SQL(", ").join(sql.Literal(v) for v in row)
                        cur.execute(
                            sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) {}").format(
                                table, col_list, vals, conflict, action
                            )
                        )
        return len(by_key)

    def update_columns(
        self,
        target_table: str,
        key_cols: Sequence[str],
        set_cols: Sequence[str],
        rows: Iterable[Sequence[object]],
    ) -> int:
        """Keyed column-subset UPDATE; returns the rows actually matched.

        Rendered as literal SQL for the same reason as :meth:`upsert` /
        :meth:`delete_keys` (parameterized WHERE/SET values match nothing on
        HeliosDB-Lite). Each row is ``(*set-values, *key-values)`` in SQL order.
        Only ``set_cols`` are written, so an omitted (e.g. unchanged-TOAST) column
        keeps its stored value — the key correctness gain over ``upsert`` on the
        DELETE+INSERT drivers.
        """
        from psycopg import sql

        set_cols = list(set_cols)
        materialized = [tuple(r) for r in rows]
        if not materialized or not set_cols:
            return 0
        nset = len(set_cols)
        table = sql.SQL(quote_table(target_table))
        updated = 0
        with self._apply_scope():
            with self.conn.cursor() as cur:
                for r in materialized:
                    setvals, keyvals = r[:nset], r[nset:]
                    sets = sql.SQL(", ").join(
                        sql.SQL("{} = {}").format(sql.Identifier(c), sql.Literal(v))
                        for c, v in zip(set_cols, setvals))
                    conds = sql.SQL(" AND ").join(
                        sql.SQL("{} = {}").format(sql.Identifier(kc), sql.Literal(v))
                        for kc, v in zip(key_cols, keyvals))
                    cur.execute(sql.SQL("UPDATE {} SET {} WHERE {}").format(table, sets, conds))
                    if cur.rowcount and cur.rowcount > 0:
                        updated += cur.rowcount
        return updated

    def delete_keys(
        self, target_table: str, key_cols: Sequence[str], keys: Iterable[Sequence[object]]
    ) -> int:
        # Literal SQL (not bind params): a parameterized WHERE matches nothing on
        # HeliosDB-Lite today. See upsert() for the rationale.
        from psycopg import sql

        materialized = [tuple(k) for k in keys]
        if not materialized:
            return 0
        # Return rows ACTUALLY deleted (summed cur.rowcount), not the number of
        # keys attempted. A target that silently no-ops a delete (e.g. a build whose
        # DELETE predicate fails to match while SELECT does) then surfaces as a
        # count shortfall the caller/validation can catch, instead of a false
        # "deleted N". rowcount is -1 only when the server reports no tag count.
        deleted = 0
        table = sql.SQL(quote_table(target_table))
        with self._apply_scope():
            with self.conn.cursor() as cur:
                sharded = self._is_proxy_sharded()
                if self.capabilities.batch_upsert and len(materialized) > 1 and not sharded:
                    for off in range(0, len(materialized), _BULK_DML_BATCH):
                        chunk = materialized[off : off + _BULK_DML_BATCH]
                        if len(key_cols) == 1:
                            in_vals = sql.SQL(", ").join(sql.Literal(k[0]) for k in chunk)
                            stmt = sql.SQL("DELETE FROM {} WHERE {} IN ({})").format(
                                table, sql.Identifier(key_cols[0]), in_vals
                            )
                        else:
                            clauses = sql.SQL(" OR ").join(
                                sql.SQL("({})").format(
                                    sql.SQL(" AND ").join(
                                        sql.SQL("{} = {}").format(sql.Identifier(kc), sql.Literal(v))
                                        for kc, v in zip(key_cols, k)
                                    )
                                )
                                for k in chunk
                            )
                            stmt = sql.SQL("DELETE FROM {} WHERE {}").format(table, clauses)
                        cur.execute(stmt)
                        if cur.rowcount and cur.rowcount > 0:
                            deleted += cur.rowcount
                else:
                    prefix = sql.SQL("/*helios:shard=all*/ ") if sharded else sql.SQL("")
                    for k in materialized:
                        conds = sql.SQL(" AND ").join(
                            sql.SQL("{} = {}").format(sql.Identifier(kc), sql.Literal(v))
                            for kc, v in zip(key_cols, k))
                        cur.execute(sql.SQL("{}DELETE FROM {} WHERE {}").format(prefix, table, conds))
                        if cur.rowcount and cur.rowcount > 0:
                            deleted += cur.rowcount
        return deleted

    def truncate(self, target_table: str) -> None:
        self.execute("TRUNCATE TABLE {}".format(quote_table(target_table)))

"""MySQL source adapter (PyMySQL).

Introspects ``information_schema`` into the canonical IR and streams table data
for the loader. The connection runs in ANSI_QUOTES mode so double-quoted
identifiers (used by the chunker's range predicates) are interpreted as
identifiers, not string literals. Columns carry the verbatim ``source_type``
(``COLUMN_TYPE`` minus ``unsigned``/``zerofill``) so the emit layer can
re-resolve with user overrides.
"""
from __future__ import annotations

import re
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from ...constants import SourceDialect
from ...core.catalog_model import (
    Column,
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
    Table,
    Trigger,
    View,
)
from ...errors import IntrospectionError, SourceConnectionError
from ...plsql.mysql_psm import (
    has_unbound_result_set,
    mysql_schedule_to_cron,
    strip_mysql_definer_and_delimiters,
)
from ...typemap.defaults import map_mysql_type
from ..base import SourceAdapter, SourceDsn

_SYS_SCHEMAS = frozenset({"mysql", "information_schema", "performance_schema", "sys"})
_NUM_LITERAL = re.compile(r"^-?\d+(\.\d+)?$")


def quote_mysql(db: str, name: str) -> str:
    return "`{}`.`{}`".format(db, name)


def _clean_coltype(column_type: str) -> str:
    # Keep length/precision AND ``unsigned`` so the type map widens unsigned
    # integers accurately (SMALLINT UNSIGNED -> INTEGER, INT UNSIGNED -> BIGINT,
    # BIGINT UNSIGNED -> NUMERIC(20,0)); strip only ``zerofill``.
    return column_type.replace(" zerofill", "").strip()


def _default(raw: object) -> Optional[str]:
    if raw is None:
        return None
    s = str(raw).strip()
    if s.upper() in ("CURRENT_TIMESTAMP", "NOW()", "CURRENT_TIMESTAMP()"):
        return "CURRENT_TIMESTAMP"
    if _NUM_LITERAL.match(s):
        return s
    # Skip string/expression defaults: the data carries the values, and replaying
    # a MySQL default expression verbatim risks cross-dialect quoting errors.
    return None


class MySQLAdapter(SourceAdapter):
    """Oracle-parity source adapter for MySQL/MariaDB."""

    dialect = SourceDialect.MYSQL

    def __init__(self, dsn: SourceDsn) -> None:
        super().__init__(dsn)
        self._conn: Any = None

    # --- lifecycle -------------------------------------------------------
    def _db(self) -> str:
        return self.dsn.schema or self.dsn.database or ""

    def connect(self) -> None:
        import pymysql  # lazy

        try:
            self._conn = pymysql.connect(
                host=self.dsn.host, port=self.dsn.port, user=self.dsn.user,
                password=self.dsn.password, database=self._db() or None,
                charset="utf8mb4", autocommit=True,
                # Bound the TCP connect wait so a firewalled source fails fast.
                connect_timeout=self.dsn.connect_timeout)
            with self._conn.cursor() as cur:
                cur.execute("SET SESSION sql_mode=CONCAT(@@sql_mode, ',ANSI_QUOTES')")
        except Exception as e:  # noqa: BLE001
            raise SourceConnectionError(
                "could not connect to MySQL at {}:{} as {}: {}".format(
                    self.dsn.host, self.dsn.port, self.dsn.user, e)) from e

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    @property
    def conn(self):
        if self._conn is None:
            raise SourceConnectionError("adapter is not connected; call connect() first")
        return self._conn

    def _q1(self, sql: str, *params: object) -> Optional[Tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    def _qall(self, sql: str, *params: object) -> List[Tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())

    def _try_qall(self, sql: str, *params: object) -> List[Tuple]:
        try:
            return self._qall(sql, *params)
        except Exception:  # noqa: BLE001
            return []

    # --- metadata --------------------------------------------------------
    def server_version(self) -> str:
        row = self._q1("SELECT VERSION()")
        return str(row[0]) if row else ""

    def default_schema(self) -> str:
        db = self._db()
        if db:
            return db
        row = self._q1("SELECT DATABASE()")
        return str(row[0]) if row and row[0] else ""

    def list_schemas(self) -> List[str]:
        return [r[0] for r in self._qall(
            "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME")
            if r[0] not in _SYS_SCHEMAS]

    # --- introspection ---------------------------------------------------
    def introspect_schema(self, schema: Optional[str] = None) -> Schema:
        db = schema or self.default_schema()
        try:
            tables = [self._table(db, name) for (name,) in self._qall(
                "SELECT TABLE_NAME FROM information_schema.TABLES "
                "WHERE TABLE_SCHEMA=%s AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME", db)]
            views = self._views(db)
            routines = self._routines(db)
            triggers = self._triggers(db)
            events = self._events(db)
        except Exception as e:  # noqa: BLE001
            raise IntrospectionError("MySQL introspection failed for {}: {}".format(db, e)) from e
        return Schema(
            name=db,
            tables=tables,
            sequences=[],
            views=views,
            routines=routines,
            triggers=triggers,
            events=events,
        )

    def _table(self, db: str, name: str) -> Table:
        cols: List[Column] = []
        for (col, coltype, nullable, default) in self._qall(
            "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT "
            "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s "
            "ORDER BY ORDINAL_POSITION", db, name):
            src = _clean_coltype(coltype)
            cols.append(Column(name=col, data_type=map_mysql_type(src),
                               nullable=(nullable == "YES"), default=_default(default),
                               source_type=src))

        pk_cols = [r[0] for r in self._qall(
            "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
            "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND CONSTRAINT_NAME='PRIMARY' "
            "ORDER BY ORDINAL_POSITION", db, name)]
        primary_key = PrimaryKey(columns=pk_cols) if pk_cols else None

        fks: List[ForeignKey] = []
        fk_rows = self._qall(
            "SELECT CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME "
            "FROM information_schema.KEY_COLUMN_USAGE "
            "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND REFERENCED_TABLE_NAME IS NOT NULL "
            "ORDER BY CONSTRAINT_NAME, ORDINAL_POSITION", db, name)
        by_name: dict = {}
        for cname, lcol, rtable, rcol in fk_rows:
            fk = by_name.get(cname)
            if fk is None:
                fk = by_name[cname] = ForeignKey(name=cname, columns=[],
                                                 references_table=rtable, references_columns=[])
            fk.columns.append(lcol)
            fk.references_columns.append(rcol)
        fks = list(by_name.values())

        indexes: List[Index] = []
        idx_by_name: dict = {}
        for iname, icol, non_unique in self._qall(
            "SELECT INDEX_NAME, COLUMN_NAME, NON_UNIQUE FROM information_schema.STATISTICS "
            "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND INDEX_NAME<>'PRIMARY' "
            "ORDER BY INDEX_NAME, SEQ_IN_INDEX", db, name):
            idx = idx_by_name.get(iname)
            if idx is None:
                idx = idx_by_name[iname] = Index(name=iname, columns=[], unique=(int(non_unique) == 0))
            idx.columns.append(IndexColumn(name=icol))
        indexes = list(idx_by_name.values())

        return Table(name=name, schema=db, columns=cols, primary_key=primary_key,
                     foreign_keys=fks, indexes=indexes)

    def _views(self, db: str) -> List[View]:
        out: List[View] = []
        for vname, vdef in self._qall(
            "SELECT TABLE_NAME, VIEW_DEFINITION FROM information_schema.VIEWS "
            "WHERE TABLE_SCHEMA=%s ORDER BY TABLE_NAME", db):
            # MySQL emits view bodies with backtick-quoted, schema-qualified
            # identifiers (`hr`.`employees`.`col`). Drop only the schema qualifier
            # (the target schema differs) but KEEP the backtick quoting intact, so
            # the target-aware view translator can render each identifier
            # correctly: a backtick alias containing a space must become
            # "zip code" on a PG-wire target, not a bare (invalid) token. Stripping
            # backticks here is lossy and was emitting unquoted multi-word aliases.
            body = re.sub(r"`{}`\.".format(re.escape(db)), "", str(vdef))
            out.append(View(name=vname, definition=body))
        return out

    def _routines(self, db: str) -> List[Routine]:
        rows = self._try_qall(
            "SELECT ROUTINE_NAME, ROUTINE_TYPE, DTD_IDENTIFIER, ROUTINE_DEFINITION, "
            "  IS_DETERMINISTIC, SQL_DATA_ACCESS "
            "FROM information_schema.ROUTINES "
            "WHERE ROUTINE_SCHEMA=%s ORDER BY ROUTINE_TYPE, ROUTINE_NAME", db)
        if not rows:
            return []

        params_by_name: Dict[Tuple[str, str], List[Tuple[str, str, str]]] = {}
        for rtype, rname, pmode, pname, dtd in self._try_qall(
            "SELECT ROUTINE_TYPE, SPECIFIC_NAME, PARAMETER_MODE, PARAMETER_NAME, DTD_IDENTIFIER "
            "FROM information_schema.PARAMETERS "
            "WHERE SPECIFIC_SCHEMA=%s AND ORDINAL_POSITION > 0 "
            "ORDER BY SPECIFIC_NAME, ORDINAL_POSITION", db):
            key = (str(rtype or "").upper(), str(rname or "").lower())
            params_by_name.setdefault(key, []).append(
                (str(pmode or "IN").upper(), str(pname or ""), str(dtd or "TEXT"))
            )

        out: List[Routine] = []
        for rname, rtype, ret_dtd, rdef, det, access in rows:
            rtype_up = str(rtype or "PROCEDURE").upper()
            kind = RoutineKind.FUNCTION if rtype_up == "FUNCTION" else RoutineKind.PROCEDURE
            raw_params = params_by_name.get((rtype_up, str(rname).lower()), [])
            params: List[Parameter] = []
            arg_ddls: List[str] = []
            for pmode, pname, ptype in raw_params:
                pm = (
                    ParameterMode.OUT
                    if pmode == "OUT"
                    else ParameterMode.INOUT
                    if pmode == "INOUT"
                    else ParameterMode.IN
                )
                params.append(Parameter(name=pname or "arg", data_type=map_mysql_type(ptype), mode=pm))
                if kind is RoutineKind.PROCEDURE:
                    arg_ddls.append("{} {} {}".format(pm.value.upper(), pname, ptype).strip())
                else:
                    arg_ddls.append("{} {}".format(pname, ptype).strip())

            ret_dt = map_mysql_type(str(ret_dtd)) if (kind is RoutineKind.FUNCTION and ret_dtd) else None

            full_ddl = ""
            show_cmd = "SHOW CREATE {} {}".format(rtype_up, quote_mysql(db, str(rname)))
            try:
                show_row = self._q1(show_cmd)
                if show_row and len(show_row) >= 3 and show_row[2]:
                    full_ddl = str(show_row[2])
            except Exception:  # noqa: BLE001
                full_ddl = ""

            if not full_ddl and rdef:
                det_kw = "DETERMINISTIC " if str(det or "").upper() == "YES" else ""
                acc_kw = "{} ".format(access) if access else ""
                ret_clause = "RETURNS {} ".format(ret_dtd) if (kind is RoutineKind.FUNCTION and ret_dtd) else ""
                full_ddl = "CREATE {} `{}`({}) {}{}{}{}".format(
                    rtype_up,
                    rname,
                    ", ".join(arg_ddls),
                    ret_clause,
                    det_kw,
                    acc_kw,
                    str(rdef).strip(),
                )

            cleaned_ddl = strip_mysql_definer_and_delimiters(full_ddl, source_schema=db)
            out.append(Routine(
                name=str(rname),
                kind=kind,
                parameters=params,
                return_type=ret_dt,
                body=cleaned_ddl,
                language="mysql_psm",
                schema=db,
                source_dialect=SourceDialect.MYSQL.value,
                returns_result_set=(kind is RoutineKind.PROCEDURE and has_unbound_result_set(cleaned_ddl)),
            ))
        return out

    def _triggers(self, db: str) -> List[Trigger]:
        rows = self._try_qall(
            "SELECT TRIGGER_NAME, EVENT_OBJECT_TABLE, ACTION_TIMING, EVENT_MANIPULATION, ACTION_STATEMENT "
            "FROM information_schema.TRIGGERS "
            "WHERE TRIGGER_SCHEMA=%s ORDER BY EVENT_OBJECT_TABLE, TRIGGER_NAME", db)
        out: List[Trigger] = []
        for tname, tbl, timing, ev, stmt in rows:
            full_ddl = ""
            try:
                show_row = self._q1("SHOW CREATE TRIGGER {}".format(quote_mysql(db, str(tname))))
                if show_row and len(show_row) >= 3 and show_row[2]:
                    full_ddl = str(show_row[2])
            except Exception:  # noqa: BLE001
                full_ddl = ""
            if not full_ddl and stmt:
                full_ddl = "CREATE TRIGGER `{}` {} {} ON `{}` FOR EACH ROW {}".format(
                    tname, str(timing or "BEFORE").upper(), str(ev or "INSERT").upper(), tbl, str(stmt).strip()
                )
            cleaned = strip_mysql_definer_and_delimiters(full_ddl, source_schema=db)
            out.append(Trigger(
                name=str(tname),
                table=str(tbl),
                timing=str(timing or "BEFORE").upper(),
                events=[str(ev or "INSERT").upper()],
                body=cleaned,
                schema=db,
            ))
        return out

    def _events(self, db: str) -> List[ScheduledEvent]:
        rows = self._try_qall(
            "SELECT EVENT_NAME, EVENT_TYPE, INTERVAL_VALUE, INTERVAL_FIELD, EXECUTE_AT, STATUS, EVENT_DEFINITION "
            "FROM information_schema.EVENTS WHERE EVENT_SCHEMA=%s ORDER BY EVENT_NAME", db)
        out: List[ScheduledEvent] = []
        for ename, etype, ival, ifield, exec_at, status, edef in rows:
            if str(etype or "").upper() == "RECURRING" and ival and ifield:
                sched = "EVERY {} {}".format(ival, ifield)
            else:
                sched = "AT {}".format(exec_at or "")
            cleaned = strip_mysql_definer_and_delimiters(str(edef or ""), source_schema=db)
            out.append(ScheduledEvent(
                name=str(ename),
                schedule=sched.strip(),
                body=cleaned,
                cron_expr=mysql_schedule_to_cron(sched),
                enabled=(str(status or "ENABLED").upper() == "ENABLED"),
                schema=db,
            ))
        return out

    # --- data ------------------------------------------------------------
    def exact_row_count(self, table: Table) -> int:
        db = table.schema or self.default_schema()
        row = self._q1("SELECT COUNT(*) FROM {}".format(quote_mysql(db, table.name)))
        return int(row[0]) if row else 0

    def numeric_pk_bounds(self, table: Table, pk_col: str):
        db = table.schema or self.default_schema()
        row = self._q1("SELECT MIN(`{0}`), MAX(`{0}`) FROM {1}".format(
            pk_col, quote_mysql(db, table.name)))
        if row and row[0] is not None and isinstance(row[0], int):
            return (int(row[0]), int(row[1]))
        return None

    def stream_rows(
        self,
        table: Table,
        columns: Sequence[str],
        where: Optional[str] = None,
        arraysize: int = 1000,
    ) -> Iterator[Tuple]:
        import pymysql.cursors  # lazy

        db = table.schema or self.default_schema()
        col_list = ", ".join("`{}`".format(c) for c in columns)
        sql = "SELECT {} FROM {}".format(col_list, quote_mysql(db, table.name))
        if where:
            sql += " WHERE {}".format(where)
        col_by_name = {c.name.lower(): c for c in table.columns}
        bit1_indices = {
            idx
            for idx, c in enumerate(columns)
            if (col_by_name.get(c.lower()) is not None
                and (col_by_name[c.lower()].source_type or "").strip().lower() in ("bit(1)", "bit"))
        }
        cur = self.conn.cursor(pymysql.cursors.SSCursor)  # server-side streaming
        try:
            cur.execute(sql)
            while True:
                batch = cur.fetchmany(arraysize)
                if not batch:
                    break
                for row in batch:
                    if bit1_indices:
                        mut = list(row)
                        for idx in bit1_indices:
                            val = mut[idx]
                            if isinstance(val, (bytes, bytearray, memoryview)):
                                raw = val.tobytes() if isinstance(val, memoryview) else bytes(val)
                                if len(raw) == 1 and raw[0] in (0, 1):
                                    mut[idx] = bool(raw[0])
                                else:
                                    raise ValueError(
                                        "MySQL BIT(1) column '{}' held unexpected bytes {!r}".format(
                                            columns[idx], raw
                                        )
                                    )
                        yield tuple(mut)
                    else:
                        yield tuple(row)
        finally:
            cur.close()

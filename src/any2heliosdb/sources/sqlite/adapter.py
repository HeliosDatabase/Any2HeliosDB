"""Zero-dependency SQLite source adapter (stdlib ``sqlite3``).

Maps SQLite schemas into the canonical IR using :func:`map_sqlite_type`,
resolves multi-column primary keys and foreign keys (including parent-PK fallback
when ``to_col`` is omitted), orders tables topologically, and streams typed rows.
"""
from __future__ import annotations

import datetime as _dt
import os
import re
import sqlite3
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from ...constants import SourceDialect
from ...core.catalog_model import (
    Column,
    DataTypeKind,
    ForeignKey,
    Index,
    IndexColumn,
    PrimaryKey,
    ReferentialAction,
    Schema,
    Table,
    Trigger,
    View,
    order_tables_by_fk,
)
from ...core.identifiers import quote_ident
from ...errors import ConfigError, SourceConnectionError
from ...typemap.defaults import map_sqlite_type
from ..base import SourceAdapter, SourceDsn

_ACTION_MAP = {
    "CASCADE": ReferentialAction.CASCADE,
    "SET NULL": ReferentialAction.SET_NULL,
    "SET DEFAULT": ReferentialAction.SET_DEFAULT,
    "RESTRICT": ReferentialAction.RESTRICT,
    "NO ACTION": ReferentialAction.NO_ACTION,
}
_INT_KINDS = frozenset({
    DataTypeKind.SMALLINT,
    DataTypeKind.INTEGER,
    DataTypeKind.BIGINT,
    DataTypeKind.SERIAL,
    DataTypeKind.BIGSERIAL,
})
_VIEW_BODY_RE = re.compile(
    r"^\s*CREATE\s+(?:TEMP(?:ORARY)?\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?.*?\bAS\s+(.+?)\s*;?\s*$",
    re.IGNORECASE | re.DOTALL,
)
_TRIG_TIMING_RE = re.compile(r"\b(INSTEAD\s+OF|BEFORE|AFTER)\b", re.IGNORECASE)
_TRIG_EVENT_RE = re.compile(r"\b(INSERT|UPDATE|DELETE)\b", re.IGNORECASE)


def _sqlite_q(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


class SQLiteAdapter(SourceAdapter):
    """Source adapter for SQLite files (or ``file:...`` URIs / ``:memory:``)."""

    dialect = SourceDialect.SQLITE

    def __init__(self, dsn: SourceDsn) -> None:
        super().__init__(dsn)
        self._conn: Optional[sqlite3.Connection] = None

    def connect(self) -> None:
        path = (self.dsn.database or self.dsn.service_name or "").strip()
        if not path:
            raise ConfigError(
                "sqlite source requires [source] database = '/path/to/database.sqlite'"
            )
        is_uri = path.startswith("file:")
        if path != ":memory:" and not is_uri and not os.path.exists(path):
            raise SourceConnectionError("SQLite database file not found: {}".format(path))
        try:
            self._conn = sqlite3.connect(
                path,
                timeout=float(self.dsn.connect_timeout),
                uri=is_uri,
            )
        except Exception as exc:  # noqa: BLE001
            raise SourceConnectionError(
                "could not open SQLite database {}: {}".format(path, exc)
            ) from exc

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise SourceConnectionError("SQLite adapter is not connected; call connect() first")
        return self._conn

    def server_version(self) -> str:
        return "SQLite {}".format(sqlite3.sqlite_version)

    def default_schema(self) -> str:
        return self.dsn.schema or "main"

    def list_schemas(self) -> List[str]:
        return ["main"]

    def introspect_schema(self, schema: Optional[str] = None) -> Schema:
        cur = self.conn.cursor()
        schema_name = schema or self.default_schema()
        cur.execute(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        raw_tables = list(cur.fetchall())

        tables: List[Table] = []
        raw_fks_by_table: Dict[str, List[Tuple[Any, ...]]] = {}
        for tbl_name, create_sql in raw_tables:
            qt = _sqlite_q(tbl_name)
            has_autoincr = "AUTOINCREMENT" in (create_sql or "").upper()

            cur.execute("PRAGMA table_info({})".format(qt))
            col_rows = list(cur.fetchall())
            columns: List[Column] = []
            pk_pairs: List[Tuple[int, str]] = []
            for _cid, cname, ctype, notnull, dflt, pk_ord in col_rows:
                decl = str(ctype or "").strip()
                dt = map_sqlite_type(decl)
                if pk_ord:
                    pk_pairs.append((int(pk_ord), str(cname)))
                is_autoincr = bool(has_autoincr and pk_ord and dt.kind in _INT_KINDS)
                columns.append(
                    Column(
                        name=str(cname),
                        data_type=dt,
                        nullable=(not bool(notnull) and not bool(pk_ord)),
                        default=None if dflt is None else str(dflt),
                        auto_increment=is_autoincr,
                        source_type=decl or "TEXT",
                    )
                )
            pk_pairs.sort(key=lambda item: item[0])
            pk = PrimaryKey(columns=[c for _, c in pk_pairs]) if pk_pairs else None

            cur.execute("PRAGMA index_list({})".format(qt))
            indexes: List[Index] = []
            for _seq, idx_name, is_unique, origin, _partial in list(cur.fetchall()):
                if str(origin) == "pk":
                    continue
                cur.execute("PRAGMA index_info({})".format(_sqlite_q(str(idx_name))))
                idx_cols = []
                for _seqno, cid, col_name in sorted(cur.fetchall(), key=lambda r: int(r[0])):
                    if col_name and int(cid) >= 0:
                        idx_cols.append(IndexColumn(name=str(col_name)))
                if idx_cols:
                    indexes.append(
                        Index(name=str(idx_name), columns=idx_cols, unique=bool(is_unique))
                    )

            cur.execute("PRAGMA foreign_key_list({})".format(qt))
            raw_fks_by_table[str(tbl_name)] = list(cur.fetchall())

            tables.append(
                Table(
                    name=str(tbl_name),
                    schema=schema_name,
                    columns=columns,
                    primary_key=pk,
                    indexes=indexes,
                )
            )

        # Second pass: resolve FK referenced columns cleanly even when REFERENCES omitted cols.
        pk_by_table: Dict[str, List[str]] = {
            t.name.lower(): (list(t.primary_key.columns) if t.primary_key else [])
            for t in tables
        }
        for t in tables:
            grouped: Dict[int, List[Tuple[int, str, str, Optional[str], str, str]]] = {}
            for row in raw_fks_by_table.get(t.name, []):
                fk_id, seq, ref_tbl, from_c, to_c, on_upd, on_del, _match = row
                grouped.setdefault(int(fk_id), []).append(
                    (int(seq), str(ref_tbl), str(from_c), None if to_c is None else str(to_c),
                     str(on_upd or ""), str(on_del or ""))
                )
            for fk_id in sorted(grouped):
                items = sorted(grouped[fk_id], key=lambda x: x[0])
                ref_tbl = items[0][1]
                parent_pk = pk_by_table.get(ref_tbl.lower(), [])
                from_cols = [it[2] for it in items]
                to_cols: List[str] = []
                for pos, it in enumerate(items):
                    if it[3]:
                        to_cols.append(it[3])
                    elif pos < len(parent_pk):
                        to_cols.append(parent_pk[pos])
                if from_cols and len(to_cols) == len(from_cols):
                    t.foreign_keys.append(
                        ForeignKey(
                            columns=from_cols,
                            references_table=ref_tbl,
                            references_columns=to_cols,
                            name="fk_{}_{}".format(t.name, fk_id),
                            on_delete=_ACTION_MAP.get(items[0][5].upper()),
                            on_update=_ACTION_MAP.get(items[0][4].upper()),
                        )
                    )

        ordered_tables = order_tables_by_fk(tables)

        cur.execute(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type = 'view' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        views: List[View] = []
        for vname, vsql in cur.fetchall():
            body = ""
            if vsql:
                m = _VIEW_BODY_RE.match(vsql)
                body = m.group(1).strip() if m else str(vsql).strip()
            views.append(View(name=str(vname), definition=body, schema=schema_name))

        cur.execute(
            "SELECT name, tbl_name, sql FROM sqlite_master "
            "WHERE type = 'trigger' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        triggers: List[Trigger] = []
        for tr_name, tr_tbl, tr_sql in cur.fetchall():
            sql_text = str(tr_sql or "")
            m_timing = _TRIG_TIMING_RE.search(sql_text)
            timing = m_timing.group(1).upper() if m_timing else "AFTER"
            events = sorted({m.group(1).upper() for m in _TRIG_EVENT_RE.finditer(sql_text)})
            triggers.append(
                Trigger(
                    name=str(tr_name),
                    table=str(tr_tbl),
                    timing=" ".join(timing.split()),
                    events=events or ["INSERT"],
                    body=sql_text,
                    schema=schema_name,
                )
            )

        return Schema(name=schema_name, tables=ordered_tables, views=views, triggers=triggers)

    def exact_row_count(self, table: Table) -> int:
        cur = self.conn.cursor()
        cur.execute("SELECT COUNT(*) FROM {}".format(_sqlite_q(table.name)))
        row = cur.fetchone()
        return int(row[0]) if row else 0

    def count_null_pk_rows(self, table: Table, pk_cols: Sequence[str]) -> int:
        if not pk_cols:
            return 0
        cond = " OR ".join("{} IS NULL".format(_sqlite_q(c)) for c in pk_cols)
        cur = self.conn.cursor()
        cur.execute("SELECT COUNT(*) FROM {} WHERE {}".format(_sqlite_q(table.name), cond))
        row = cur.fetchone()
        return int(row[0]) if row else 0

    def numeric_pk_bounds(self, table: Table, pk_col: str) -> Optional[Tuple[int, int]]:
        col_kind = None
        for c in table.columns:
            if c.name == pk_col:
                col_kind = c.data_type.kind
                break
        if col_kind not in _INT_KINDS:
            return None
        cur = self.conn.cursor()
        cur.execute(
            "SELECT MIN({c}), MAX({c}) FROM {t}".format(
                c=_sqlite_q(pk_col), t=_sqlite_q(table.name)
            )
        )
        row = cur.fetchone()
        if not row or row[0] is None or row[1] is None:
            return None
        try:
            return int(row[0]), int(row[1])
        except (TypeError, ValueError):
            return None

    def stream_rows(
        self,
        table: Table,
        columns: Sequence[str],
        where: Optional[str] = None,
        arraysize: int = 1000,
    ) -> Iterator[Tuple]:
        kind_by_col = {c.name: c.data_type.kind for c in table.columns}
        col_kinds = [kind_by_col.get(col) for col in columns]
        needs_norm = any(
            k in (
                DataTypeKind.BOOLEAN,
                DataTypeKind.BYTEA,
                DataTypeKind.DATE,
                DataTypeKind.TIMESTAMP,
                DataTypeKind.TIMESTAMPTZ,
                DataTypeKind.NUMERIC,
                DataTypeKind.DECIMAL,
            )
            for k in col_kinds
        )

        cols_sql = ", ".join(_sqlite_q(c) for c in columns)
        sql = "SELECT {} FROM {}".format(cols_sql, quote_ident(table.name))
        if where:
            sql += " WHERE {}".format(where)
        cur = self.conn.cursor()
        cur.execute(sql)
        while True:
            batch = cur.fetchmany(max(1, int(arraysize)))
            if not batch:
                break
            if not needs_norm:
                for row in batch:
                    yield tuple(row)
                continue
            for row in batch:
                vals = list(row)
                for idx, k in enumerate(col_kinds):
                    v = vals[idx]
                    if v is None:
                        continue
                    if k is DataTypeKind.BOOLEAN:
                        if isinstance(v, (int, bool)):
                            vals[idx] = bool(v)
                        elif isinstance(v, str):
                            low = v.strip().lower()
                            if low in ("1", "true", "t", "yes", "y"):
                                vals[idx] = True
                            elif low in ("0", "false", "f", "no", "n"):
                                vals[idx] = False
                    elif k is DataTypeKind.BYTEA:
                        if isinstance(v, memoryview):
                            vals[idx] = v.tobytes()
                    elif k is DataTypeKind.DATE and isinstance(v, str):
                        try:
                            vals[idx] = _dt.date.fromisoformat(v[:10])
                        except ValueError:
                            pass
                    elif k in (DataTypeKind.TIMESTAMP, DataTypeKind.TIMESTAMPTZ) and isinstance(v, str):
                        try:
                            vals[idx] = _dt.datetime.fromisoformat(v.replace("Z", "+00:00"))
                        except ValueError:
                            pass
                    elif k in (DataTypeKind.NUMERIC, DataTypeKind.DECIMAL) and not isinstance(v, Decimal):
                        try:
                            vals[idx] = Decimal(str(v))
                        except (InvalidOperation, ValueError):
                            pass
                yield tuple(vals)

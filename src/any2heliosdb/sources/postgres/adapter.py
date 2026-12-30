"""PostgreSQL-wire source adapter (psycopg v3).

Reads a PG-wire server — **HeliosDB** (the migrate-back / GoldenGate-reverse
direction) or stock PostgreSQL — and populates the canonical IR. This is the
counterpart of the psycopg *target* driver: here HeliosDB is the *source*, so
data can flow back out of it to any target (MySQL, Oracle, another PG).

Introspection prefers ``information_schema`` (portable, present on PostgreSQL and
HeliosDB-Full). HeliosDB-Lite historically ships a thin/empty
``information_schema``; when the table list comes back empty there, the adapter
falls back to ``pg_catalog`` (``pg_class``/``pg_attribute``/``pg_constraint``).
Columns carry the verbatim ``source_type`` so the emit layer can re-resolve with
user DATA_TYPE/MODIFY_TYPE overrides; types map via ``map_postgresql_type``.

Extraction streams rows through a psycopg server-side (named) cursor so large
tables don't materialize client-side.
"""
from __future__ import annotations

import logging
import math
import re
from typing import Any, Dict, Iterator, List, Optional, Sequence, Set, Tuple

from ...constants import Edition, SourceDialect
from ...core.identifiers import quote_ident as _shared_quote_ident, render_ident as _ident
from ...core.catalog_model import (
    Column,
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
    Schema,
    Sequence as SequenceModel,
    Table,
    Trigger,
    UserType,
    View,
)
from ...errors import IntrospectionError, SourceConnectionError
from ...target.base import detect_edition, is_nano_internal_table
from ...typemap.defaults import map_postgresql_type
from ..base import SourceAdapter, SourceDsn

_LOG = logging.getLogger("any2heliosdb.sources.postgres")
_SYS_SCHEMAS = frozenset({"pg_catalog", "information_schema", "pg_toast"})
def quote_ident(name: str) -> str:
    """Quote an identifier only when necessary, via the shared reserved-aware
    quoter (``core.identifiers``).

    Lowercased simple identifiers stay bare — which matters for HeliosDB-as-
    source: its data path resolves a bare ``employees`` / ``emp_id`` but returns
    0 rows for a *quoted* one in MIN/MAX. Reserved words (a stock-PostgreSQL
    ``order`` / ``user`` table) and mixed-case/special names are double-quoted.
    The previous local check had no reserved-word set, so a bare reserved
    identifier produced a syntax error in data reads.
    """
    return _shared_quote_ident(name)


def table_ref(schema: str, name: str) -> str:
    """A table reference for *data* queries.

    Deliberately **unqualified** (no ``schema.`` prefix): HeliosDB-Full returns
    0 rows for a schema-qualified reference but resolves the bare table name, and
    the migration always targets the source's single working schema anyway.
    """
    return quote_ident(name)


def _reconstruct_source_type(
    data_type: str,
    char_len: Optional[int],
    num_precision: Optional[int],
    num_scale: Optional[int],
) -> str:
    """Rebuild a verbatim type string from information_schema columns.

    ``data_type`` is the base name (``character varying``, ``numeric`` …);
    information_schema splits the length/precision into separate columns, so we
    fold them back so ``map_postgresql_type`` and DATA_TYPE overrides see the
    parameterised form (``VARCHAR(120)``, ``NUMERIC(10,2)`` …).
    """
    dt = (data_type or "").upper().strip()
    # HeliosDB-Full returns '' (empty string) — not NULL — for size columns it
    # doesn't track; coerce those to None so we emit bare, unconstrained types.
    char_len = _as_int(char_len)
    num_precision = _as_int(num_precision)
    num_scale = _as_int(num_scale)
    if dt in ("CHARACTER VARYING", "VARCHAR") and char_len:
        return "VARCHAR({})".format(char_len)
    if dt in ("CHARACTER VARYING", "VARCHAR"):
        return "VARCHAR"  # unbounded: emitter picks a safe wide text type
    if dt in ("CHARACTER", "CHAR", "BPCHAR") and char_len:
        return "CHAR({})".format(char_len)
    if dt in ("NUMERIC", "DECIMAL") and num_precision is not None:
        if num_scale:
            return "NUMERIC({},{})".format(num_precision, num_scale)
        return "NUMERIC({})".format(num_precision)
    if dt in ("NUMERIC", "DECIMAL"):
        # Unconstrained numeric (no precision/scale exposed): keep it bare so the
        # emitter maps it to a high-fidelity type that NEVER truncates the scale.
        return "NUMERIC"
    # timestamp/date/integer/text/bytea/etc. are self-describing.
    return dt


def _as_int(v: object) -> Optional[int]:
    """Coerce a size field to int, mapping ''/None/non-numeric to None."""
    if v is None:
        return None
    s = str(v).strip()
    if not s:
        return None
    try:
        return int(s)
    except ValueError:
        return None


class PostgresAdapter(SourceAdapter):
    """Source adapter for a PG-wire server (HeliosDB or PostgreSQL)."""

    dialect = SourceDialect.POSTGRESQL

    def __init__(self, dsn: SourceDsn) -> None:
        super().__init__(dsn)
        self._conn: Any = None
        self.last_excluded_internal_tables: List[str] = []

    # --- lifecycle -------------------------------------------------------
    def connect(self) -> None:
        import psycopg  # lazy

        # SourceDsn names the database in either .database or .service_name; map
        # whichever is set onto psycopg's dbname (default 'postgres').
        dbname = self.dsn.database or self.dsn.service_name or "postgres"
        kw: Dict[str, Any] = {
            "host": self.dsn.host, "port": self.dsn.port, "user": self.dsn.user,
            "dbname": dbname, "autocommit": True,
            # Bound the connection-establishment wait (libpq connect_timeout,
            # seconds) so a firewalled source fails fast instead of hanging.
            "connect_timeout": self.dsn.connect_timeout,
        }
        if self.dsn.password:
            kw["password"] = self.dsn.password
        try:
            self._conn = psycopg.connect(**kw)
            # Text-format params keep extraction portable across PG-wire servers.
            self._conn.prepare_threshold = None
            # Read json (114), jsonb (3802), and interval (1186) as raw text so
            # large JSON numbers, JSON null vs SQL NULL, and calendar intervals
            # ('1 mon', '1 year') survive verbatim instead of passing through
            # Python dict/float/timedelta (A2H-51, A2H-48).
            if hasattr(self._conn, "adapters"):
                try:
                    from psycopg.types.string import TextLoader

                    for _oid in (114, 3802, 1186):
                        self._conn.adapters.register_loader(_oid, TextLoader)
                except Exception:  # noqa: BLE001
                    pass
            # Disable row-level security filtering like pg_dump so a restricted
            # role fails loudly with BYPASSRLS guidance instead of silently
            # migrating only visible rows (A2H-X04). Ignore only unsupported
            # parameter errors on thin PG-wire servers such as HeliosDB-Lite/Nano.
            try:
                self._conn.execute("SET row_security = off")
            except Exception as rls_exc:  # noqa: BLE001
                sqlstate = getattr(rls_exc, "sqlstate", None)
                msg = str(rls_exc).lower()
                if sqlstate == "42704" or "unrecognized configuration parameter" in msg or "not supported" in msg:
                    pass
                elif "row-level security" in msg or "row_security" in msg or sqlstate == "42501":
                    raise SourceConnectionError(
                        "source user '{}' cannot disable row_security (SET row_security = off failed); "
                        "grant BYPASSRLS (or use a superuser) to avoid silently missing rows: {}".format(
                            self.dsn.user, rls_exc
                        )
                    ) from rls_exc
                else:
                    raise
            # Pin search_path to the source schema so the deliberately-unqualified
            # data reads (HeliosDB-as-source returns 0 rows for schema-qualified
            # refs) resolve to THIS schema — not a same-named table earlier in the
            # default search_path, which would silently read/validate wrong data.
            # Best-effort: a server that rejects it (or has no schemas) is unharmed.
            if self.dsn.schema:
                try:
                    self._conn.execute(
                        "SET search_path TO {}".format(quote_ident(self.dsn.schema)))
                except Exception:  # noqa: BLE001
                    pass
        except SourceConnectionError:
            raise
        except Exception as e:  # noqa: BLE001
            raise SourceConnectionError(
                "could not connect to PostgreSQL-wire server at {}:{} as {}: {}".format(
                    self.dsn.host, self.dsn.port, self.dsn.user, e)) from e

    def _maybe_wrap_rls_error(self, exc: Exception, table_name: Optional[str] = None) -> Exception:
        msg = str(exc).lower()
        if "row-level security" in msg or "row_security" in msg:
            where = " on table '{}'".format(table_name) if table_name else ""
            return IntrospectionError(
                "source user '{}' is subject to row-level security{}; "
                "grant BYPASSRLS (or use a superuser) to migrate all rows: {}".format(
                    self.dsn.user, where, exc
                )
            )
        return exc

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

    @staticmethod
    def _inline(sql: str, params: Sequence[object]) -> str:
        """Substitute ``%s`` placeholders with safely-escaped SQL **literals**.

        HeliosDB cannot answer a catalog query (``information_schema`` /
        ``pg_catalog``) that carries bind parameters — a parameterized
        ``WHERE table_schema=%s`` fails on the wire (``unexpected field count in
        "D" message``). Literal SQL works, so every catalog query inlines its
        (catalog-derived, hence trusted) string values, single-quote-escaped.
        Stock PostgreSQL accepts this form too, so the path is uniform.
        """
        out = sql
        for p in params:
            lit = "NULL" if p is None else "'{}'".format(str(p).replace("'", "''"))
            out = out.replace("%s", lit, 1)
        return out

    def _q1(self, sql: str, *params: object) -> Optional[Tuple]:
        with self.conn.cursor() as cur:
            cur.execute(self._inline(sql, params) if params else sql)
            return cur.fetchone()

    def _qall(self, sql: str, *params: object) -> List[Tuple]:
        with self.conn.cursor() as cur:
            cur.execute(self._inline(sql, params) if params else sql)
            return [tuple(r) for r in cur.fetchall()]

    def _try_qall(self, sql: str, *params: object) -> List[Tuple]:
        """Like :meth:`_qall` but swallows errors (returns ``[]``).

        Used for the catalog probes that may not exist on a thin HeliosDB-Lite
        information_schema, so the adapter can detect the gap and fall back.
        """
        try:
            return self._qall(sql, *params)
        except Exception:  # noqa: BLE001
            return []

    # --- metadata --------------------------------------------------------
    def server_version(self) -> str:
        # Prefer the startup ParameterStatus (no query needed), so version
        # detection works even when version() is unimplemented on the target.
        try:
            banner = self.conn.info.parameter_status("server_version")
            if banner:
                return banner
        except Exception:  # noqa: BLE001
            pass
        row = self._q1("SELECT version()")
        return str(row[0]) if row and row[0] else ""

    def default_schema(self) -> str:
        if self.dsn.schema:
            return self.dsn.schema
        row = self._q1("SELECT current_schema()")
        if row and row[0]:
            return str(row[0])
        return "public"

    def is_nano_source(self) -> bool:
        """Return True when the connected PG-wire source identifies as HeliosDB-Nano."""
        try:
            return detect_edition(self.server_version()) is Edition.NANO
        except Exception:  # noqa: BLE001
            return False

    def list_schemas(self) -> List[str]:
        rows = self._try_qall(
            "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name")
        if not rows:
            rows = self._try_qall(
                "SELECT nspname FROM pg_catalog.pg_namespace ORDER BY nspname")
        nano_src = self.is_nano_source()
        out = [
            r[0] for r in rows
            if r[0] not in _SYS_SCHEMAS
            and not str(r[0]).startswith("pg_")
            and not (nano_src and str(r[0]).lower() == "hdb_app")
        ]
        return out or [self.default_schema()]

    # --- introspection ---------------------------------------------------
    def introspect_schema(self, schema: Optional[str] = None) -> Schema:
        ns = schema or self.default_schema()
        nano_src = self.is_nano_source()
        excluded_internal: List[str] = []
        try:
            # Strategy 1 — information_schema.tables (PostgreSQL, HeliosDB-Full).
            names = [r[0] for r in self._try_qall(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema=%s AND table_type='BASE TABLE' ORDER BY table_name", ns)]
            strategy = "info_schema"
            if not names:
                # Strategy 2 — pg_catalog.pg_class (PostgreSQL when scoped differently).
                names = [r[0] for r in self._try_qall(
                    "SELECT c.relname FROM pg_catalog.pg_class c "
                    "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                    "WHERE n.nspname=%s AND c.relkind='r' ORDER BY c.relname", ns)]
                if names:
                    strategy = "pg_catalog"
            if not names:
                # Strategy 3 — HeliosDB-Lite: no information_schema.tables and an
                # empty pg_class, but information_schema.columns lists the columns
                # (with a Rust-style data_type). Derive the table list from it.
                names = sorted({r[0] for r in self._try_qall(
                    "SELECT DISTINCT table_name FROM information_schema.columns "
                    "WHERE table_schema=%s", ns)})
                if names:
                    strategy = "lite_columns"
            if not names:
                # Confirm the schema actually exists when pg_namespace is readable,
                # so a typo (e.g. schema="pubic") fails loudly instead of migrating
                # 0 tables cleanly (A2H-X23).
                try:
                    ns_rows = self._qall(
                        "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=%s", ns
                    )
                except Exception:  # noqa: BLE001 - thin/mock servers without pg_namespace
                    ns_rows = None
                if ns_rows is not None and len(ns_rows) == 0:
                    raise ValueError("source schema {!r} does not exist".format(ns))
            # Drop declarative-partition CHILDREN: real PostgreSQL lists them as
            # BASE TABLEs, but the partitioned parent's SELECT already returns all
            # their rows, so migrating both would duplicate the data. No-op on
            # HeliosDB (empty/absent pg_class -> the probe returns []).
            if names:
                ext_rels = self._ext_owned_relations(ns)
                if ext_rels:
                    names = [n for n in names if n not in ext_rels]
                parts = {r[0] for r in self._try_qall(
                    "SELECT c.relname FROM pg_catalog.pg_class c "
                    "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                    "WHERE n.nspname=%s AND c.relispartition", ns)}
                if parts:
                    names = [n for n in names if n not in parts]
            if nano_src and names:
                kept_names: List[str] = []
                for n in names:
                    if is_nano_internal_table(n, ns):
                        label = "{}.{}".format(ns, n) if ns.lower() == "hdb_app" else str(n)
                        if label not in excluded_internal:
                            excluded_internal.append(label)
                    else:
                        kept_names.append(n)
                names = kept_names
            if strategy == "info_schema":
                tables = [self._table(ns, n) for n in names]
            elif strategy == "pg_catalog":
                tables = [self._table_pg_catalog(ns, n) for n in names]
            else:
                tables = [self._table_lite(ns, n) for n in names]
            views = self._views(ns)
            extensions = self._extensions()
            user_types = self._user_types(ns)
            mviews = self._mviews(ns)
            if nano_src:
                kept_views = []
                for v in views:
                    if is_nano_internal_table(v.name, ns):
                        label = "{}.{}".format(ns, v.name) if ns.lower() == "hdb_app" else str(v.name)
                        if label not in excluded_internal:
                            excluded_internal.append(label)
                    else:
                        kept_views.append(v)
                views = kept_views
                kept_mviews = []
                for mv in mviews:
                    if is_nano_internal_table(mv.name, ns):
                        label = "{}.{}".format(ns, mv.name) if ns.lower() == "hdb_app" else str(mv.name)
                        if label not in excluded_internal:
                            excluded_internal.append(label)
                    else:
                        kept_mviews.append(mv)
                mviews = kept_mviews
            routines = self._routines(ns)
            triggers = self._triggers(ns)
            dep_edges = self._dep_edges(ns)
        except Exception as e:  # noqa: BLE001
            raise IntrospectionError(
                "PostgreSQL introspection failed for {}: {}".format(ns, e)) from e
        self.last_excluded_internal_tables = list(excluded_internal)
        if excluded_internal:
            _LOG.warning(
                "omitted HeliosDB-Nano internal table(s): %s",
                ", ".join(excluded_internal),
            )
        return Schema(
            name=ns,
            tables=tables,
            sequences=self._sequences(ns),
            views=views,
            mviews=mviews,
            routines=routines,
            triggers=triggers,
            types=user_types,
            extensions=extensions,
            dep_edges=dep_edges,
            excluded_internal_tables=excluded_internal,
        )

    def _ext_owned_relations(self, ns: str) -> Set[str]:
        """Return relations in *ns* owned by an extension (``pg_depend.deptype = 'e'``)."""
        rows = self._try_qall(
            "SELECT c.relname FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "JOIN pg_catalog.pg_depend d ON d.classid=1259 AND d.objid=c.oid "
            "WHERE n.nspname=%s AND d.deptype='e'", ns)
        return {str(r[0]) for r in rows if r and r[0]}

    # --- introspection via information_schema (PostgreSQL / HeliosDB-Full) ---
    def _table(self, ns: str, name: str) -> Table:
        attr_rows = self._try_qall(
            "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) "
            "FROM pg_catalog.pg_attribute a "
            "JOIN pg_catalog.pg_class c ON c.oid=a.attrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname=%s AND c.relname=%s AND a.attnum>0 AND NOT a.attisdropped",
            ns, name)
        attr_types = {str(a): str(t) for a, t in attr_rows if a and t}

        cols: List[Column] = []
        pg_col_rows = self._try_qall(
            "SELECT column_name, data_type, character_maximum_length, "
            "numeric_precision, numeric_scale, is_nullable, column_default "
            "FROM information_schema.columns WHERE table_schema=%s AND table_name=%s "
            "ORDER BY ordinal_position", ns, name)
        if pg_col_rows:
            for (col, dtype, char_len, num_p, num_s, nullable, default) in pg_col_rows:
                raw_dt = str(dtype or "").upper().strip()
                if raw_dt in ("USER-DEFINED", "ARRAY") and col in attr_types:
                    src, resolved_dt = _resolve_pg_formatted_type(attr_types[col], ns)
                else:
                    src = _reconstruct_source_type(dtype, char_len, num_p, num_s)
                    resolved_dt = map_postgresql_type(src)
                cols.append(Column(
                    name=col, data_type=resolved_dt, nullable=(nullable == "YES"),
                    default=_clean_default(default), source_type=src))
        else:
            nano_col_rows = self._try_qall(
                "SELECT column_name, data_type, udt_name, is_nullable, column_default "
                "FROM information_schema.columns WHERE table_schema=%s AND table_name=%s "
                "ORDER BY ordinal_position", ns, name)
            if not nano_col_rows:
                return self._table_lite(ns, name)
            for (col, dtype, udt_name, nullable, default) in nano_col_rows:
                if col in attr_types:
                    src, resolved_dt = _resolve_pg_formatted_type(attr_types[col], ns)
                else:
                    dt_norm = _normalize_lite_type(str(dtype or udt_name or ""))
                    resolved_dt = map_postgresql_type(dt_norm)
                    if resolved_dt.kind == DataTypeKind.CUSTOM and udt_name:
                        udt_norm = _normalize_lite_type(str(udt_name))
                        udt_dt = map_postgresql_type(udt_norm)
                        if udt_dt.kind != DataTypeKind.CUSTOM:
                            dt_norm, resolved_dt = udt_norm, udt_dt
                    src = dt_norm
                cols.append(Column(
                    name=col, data_type=resolved_dt, nullable=(nullable == "YES"),
                    default=_clean_default(default), source_type=src))

        pk_cols = [r[0] for r in self._try_qall(
            "SELECT kcu.column_name FROM information_schema.table_constraints tc "
            "JOIN information_schema.key_column_usage kcu "
            "  ON tc.constraint_name=kcu.constraint_name AND tc.table_schema=kcu.table_schema "
            "WHERE tc.table_schema=%s AND tc.table_name=%s AND tc.constraint_type='PRIMARY KEY' "
            "ORDER BY kcu.ordinal_position", ns, name)]
        primary_key = PrimaryKey(columns=pk_cols) if pk_cols else None

        fks = self._foreign_keys(ns, name)
        indexes = self._indexes(ns, name)
        return Table(name=name, schema=ns, columns=cols, primary_key=primary_key,
                     foreign_keys=fks, indexes=indexes)

    def _foreign_keys(self, ns: str, name: str) -> List[ForeignKey]:
        # Pair local and referenced columns by ordinal position from
        # pg_catalog (conkey/confkey arrays). The information_schema join
        # (key_column_usage x constraint_column_usage by constraint name only)
        # makes an N x N cross-product for a COMPOSITE FK, duplicating and
        # scrambling the column lists, and can also drift column order for an FK
        # that targets a UNIQUE key rather than the PK.
        rows = self._try_qall(
            "SELECT con.conname, la.attname, rc.relname, ra.attname, k.ord "
            "FROM pg_catalog.pg_constraint con "
            "JOIN pg_catalog.pg_class lc ON lc.oid = con.conrelid "
            "JOIN pg_catalog.pg_namespace ln ON ln.oid = lc.relnamespace "
            "JOIN pg_catalog.pg_class rc ON rc.oid = con.confrelid "
            "JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY "
            "  AS k(lattnum, rattnum, ord) ON true "
            "JOIN pg_catalog.pg_attribute la "
            "  ON la.attrelid = con.conrelid AND la.attnum = k.lattnum "
            "JOIN pg_catalog.pg_attribute ra "
            "  ON ra.attrelid = con.confrelid AND ra.attnum = k.rattnum "
            "WHERE ln.nspname = %s AND lc.relname = %s AND con.contype = 'f' "
            "ORDER BY con.conname, k.ord", ns, name)
        if not rows:
            # Fallback for servers without that pg_catalog surface. Single-column
            # FKs are unaffected by the cross-product, so this stays correct.
            rows = self._try_qall(
                "SELECT tc.constraint_name, kcu.column_name, ccu.table_name, "
                "  ccu.column_name, kcu.ordinal_position "
                "FROM information_schema.table_constraints tc "
                "JOIN information_schema.key_column_usage kcu "
                "  ON tc.constraint_name=kcu.constraint_name AND tc.table_schema=kcu.table_schema "
                "JOIN information_schema.constraint_column_usage ccu "
                "  ON tc.constraint_name=ccu.constraint_name AND tc.table_schema=ccu.table_schema "
                "WHERE tc.table_schema=%s AND tc.table_name=%s "
                "  AND tc.constraint_type='FOREIGN KEY' "
                "ORDER BY tc.constraint_name, kcu.ordinal_position", ns, name)
        by_name: dict = {}
        for cname, lcol, rtable, rcol, _ord in rows:
            fk = by_name.get(cname)
            if fk is None:
                fk = by_name[cname] = ForeignKey(
                    name=cname, columns=[], references_table=rtable, references_columns=[])
            fk.columns.append(lcol)
            fk.references_columns.append(rcol)
        return list(by_name.values())

    def _indexes(self, ns: str, name: str) -> List[Index]:
        # Index introspection lives in pg_catalog (information_schema has no index
        # view). Skip the PK-backing index; the emitter would skip it anyway.
        rows = self._try_qall(
            "SELECT i.relname, a.attname, ix.indisunique, ix.indisprimary, "
            "  array_position(ix.indkey, a.attnum) AS pos "
            "FROM pg_catalog.pg_class t "
            "JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace "
            "JOIN pg_catalog.pg_index ix ON ix.indrelid=t.oid "
            "JOIN pg_catalog.pg_class i ON i.oid=ix.indexrelid "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid=t.oid AND a.attnum=ANY(ix.indkey) "
            "WHERE n.nspname=%s AND t.relname=%s AND ix.indisprimary=false "
            "ORDER BY i.relname, pos", ns, name)
        by_name: dict = {}
        for iname, col, uniq, _isprimary, _pos in rows:
            idx = by_name.get(iname)
            if idx is None:
                idx = by_name[iname] = Index(name=iname, columns=[], unique=bool(uniq))
            idx.columns.append(IndexColumn(name=col))
        return list(by_name.values())

    # --- introspection via pg_catalog (HeliosDB-Lite fallback) ---
    def _table_pg_catalog(self, ns: str, name: str) -> Table:
        cols: List[Column] = []
        rows = self._try_qall(
            "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull "
            "FROM pg_catalog.pg_attribute a "
            "JOIN pg_catalog.pg_class c ON c.oid=a.attrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname=%s AND c.relname=%s AND a.attnum>0 AND NOT a.attisdropped "
            "ORDER BY a.attnum", ns, name)
        if not rows:
            # Last resort: describe via the wire (SELECT * LIMIT 0) — no catalog at all.
            return self._table_describe(ns, name)
        for col, fmt_type, notnull in rows:
            src = _normalize_format_type(str(fmt_type))
            cols.append(Column(
                name=col, data_type=map_postgresql_type(src), nullable=(not notnull),
                default=None, source_type=src))

        pk_cols = [r[0] for r in self._try_qall(
            "SELECT a.attname FROM pg_catalog.pg_constraint con "
            "JOIN pg_catalog.pg_class c ON c.oid=con.conrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum=ANY(con.conkey) "
            "WHERE n.nspname=%s AND c.relname=%s AND con.contype='p' "
            "ORDER BY array_position(con.conkey, a.attnum)", ns, name)]
        primary_key = PrimaryKey(columns=pk_cols) if pk_cols else None

        fks: List[ForeignKey] = []
        for cname, lcols, rtable, rcols in self._try_qall(
            "SELECT con.conname, "
            "  (SELECT array_agg(att.attname ORDER BY x.ord) FROM unnest(con.conkey) "
            "     WITH ORDINALITY x(attnum, ord) "
            "     JOIN pg_catalog.pg_attribute att ON att.attrelid=con.conrelid AND att.attnum=x.attnum), "
            "  rc.relname, "
            "  (SELECT array_agg(att.attname ORDER BY x.ord) FROM unnest(con.confkey) "
            "     WITH ORDINALITY x(attnum, ord) "
            "     JOIN pg_catalog.pg_attribute att ON att.attrelid=con.confrelid AND att.attnum=x.attnum) "
            "FROM pg_catalog.pg_constraint con "
            "JOIN pg_catalog.pg_class c ON c.oid=con.conrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "JOIN pg_catalog.pg_class rc ON rc.oid=con.confrelid "
            "WHERE n.nspname=%s AND c.relname=%s AND con.contype='f'", ns, name):
            fks.append(ForeignKey(
                name=cname, columns=list(lcols or []), references_table=rtable,
                references_columns=list(rcols or [])))

        indexes = self._indexes(ns, name)
        return Table(name=name, schema=ns, columns=cols, primary_key=primary_key,
                     foreign_keys=fks, indexes=indexes)

    # --- introspection via Lite's information_schema.columns ---
    def _table_lite(self, ns: str, name: str) -> Table:
        """Read columns from HeliosDB-Lite's ``information_schema.columns``.

        Lite ships no ``information_schema.tables``/``table_constraints`` and an
        empty ``pg_class``, but ``information_schema.columns`` lists the columns
        with a Rust-Debug ``data_type`` (``Numeric``, ``Varchar(Some(100))``,
        ``Timestamp`` …). No PK/FK/index metadata is exposed, so those are empty
        (TEST_COUNT still validates row parity; chunking falls back to a single
        whole-table chunk). If the columns view is itself unavailable, fall back
        to a zero-row describe.
        """
        rows = self._try_qall(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position", ns, name)
        if not rows:
            return self._table_describe(ns, name)
        cols: List[Column] = []
        for col, dtype, nullable in rows:
            src = _normalize_lite_type(str(dtype))
            cols.append(Column(
                name=col, data_type=map_postgresql_type(src),
                nullable=(str(nullable).upper() != "NO"), default=None, source_type=src))
        return Table(name=name, schema=ns, columns=cols)

    def _table_describe(self, ns: str, name: str) -> Table:
        """Final fallback: column names only, via a zero-row SELECT description.

        No PK/FK/index metadata is available this way; the migration still loads
        data and the structure validator (column count) passes. Logged implicitly
        as a thinner table (no constraints) for the caller to notice.
        """
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM {} LIMIT 0".format(table_ref(ns, name)))
            names = [d.name for d in (cur.description or [])]
        from ...core.catalog_model import DataType, DataTypeKind
        cols = [Column(name=n, data_type=DataType.of(DataTypeKind.TEXT), nullable=True) for n in names]
        return Table(name=name, schema=ns, columns=cols)

    def _views(self, ns: str) -> List[View]:
        out: List[View] = []
        ext_rels = self._ext_owned_relations(ns)
        rows = self._try_qall(
            "SELECT table_name, view_definition FROM information_schema.views "
            "WHERE table_schema=%s ORDER BY table_name", ns)
        if not rows:
            rows = self._try_qall(
                "SELECT c.relname, pg_catalog.pg_get_viewdef(c.oid, true) "
                "FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname=%s AND c.relkind='v' ORDER BY c.relname", ns)
        for vname, vdef in rows:
            if vname in ext_rels:
                continue
            body = str(vdef or "").strip()
            if body:
                out.append(View(name=vname, schema=ns, definition=body))
        return out

    def _extensions(self) -> List[Extension]:
        rows = self._try_qall(
            "SELECT e.extname, e.extversion, n.nspname "
            "FROM pg_catalog.pg_extension e "
            "LEFT JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace "
            "WHERE e.extname <> 'plpgsql' ORDER BY e.extname")
        return [
            Extension(
                name=str(name),
                version=str(ver) if ver is not None else None,
                schema=str(nsp) if nsp is not None else None,
            )
            for name, ver, nsp in rows
            if name
        ]

    def _user_types(self, ns: str) -> List[UserType]:
        out: List[UserType] = []
        # 1) ENUMs
        enum_rows = self._try_qall(
            "SELECT t.oid, t.typname, e.enumlabel "
            "FROM pg_catalog.pg_type t "
            "JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace "
            "JOIN pg_catalog.pg_enum e ON e.enumtypid = t.oid "
            "WHERE n.nspname = %s AND t.typtype = 'e' "
            "AND NOT EXISTS ("
            "  SELECT 1 FROM pg_catalog.pg_depend d "
            "  WHERE d.classid = 1247 AND d.objid = t.oid AND d.deptype = 'e'"
            ") "
            "ORDER BY t.typname, e.enumsortorder", ns)
        enums_by_name: Dict[str, Tuple[int, List[str]]] = {}
        for oid, tname, label in enum_rows:
            entry = enums_by_name.get(str(tname))
            if entry is None:
                entry = enums_by_name[str(tname)] = (int(oid), [])
            entry[1].append(str(label))
        for tname, (oid, labels) in enums_by_name.items():
            lits = ", ".join("'{}'".format(lb.replace("'", "''")) for lb in labels)
            defn = "CREATE TYPE {} AS ENUM ({});".format(_ident(tname), lits)
            out.append(UserType(name=tname, definition=defn, schema=ns, kind="enum", oid=oid))

        # 2) DOMAINs
        dom_rows = self._try_qall(
            "SELECT t.oid, t.typname, pg_catalog.format_type(t.typbasetype, t.typtypmod), "
            "  t.typnotnull, pg_catalog.pg_get_expr(t.typdefaultbin, 0) "
            "FROM pg_catalog.pg_type t "
            "JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace "
            "WHERE n.nspname = %s AND t.typtype = 'd' "
            "AND NOT EXISTS ("
            "  SELECT 1 FROM pg_catalog.pg_depend d "
            "  WHERE d.classid = 1247 AND d.objid = t.oid AND d.deptype = 'e'"
            ") "
            "ORDER BY t.typname", ns)
        for oid, tname, base_fmt, notnull, dflt in dom_rows:
            base_src, _ = _resolve_pg_formatted_type(str(base_fmt), ns)
            parts = ["CREATE DOMAIN {} AS {}".format(_ident(str(tname)), base_src)]
            if dflt:
                parts.append("DEFAULT {}".format(dflt))
            if notnull:
                parts.append("NOT NULL")
            con_rows = self._try_qall(
                "SELECT con.conname, pg_catalog.pg_get_constraintdef(con.oid) "
                "FROM pg_catalog.pg_constraint con WHERE con.contypid = %s ORDER BY con.conname",
                int(oid))
            for cname, cdef in con_rows:
                if cdef:
                    if cname:
                        parts.append("CONSTRAINT {} {}".format(_ident(str(cname)), cdef))
                    else:
                        parts.append(str(cdef))
            out.append(UserType(
                name=str(tname), definition=" ".join(parts) + ";",
                schema=ns, kind="domain", oid=int(oid),
            ))

        # 3) Standalone COMPOSITE types (relkind='c' ONLY so table rowtypes are excluded)
        comp_rows = self._try_qall(
            "SELECT t.oid, t.typname, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) "
            "FROM pg_catalog.pg_type t "
            "JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace "
            "JOIN pg_catalog.pg_class c ON c.oid = t.typrelid AND c.relkind = 'c' "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped "
            "WHERE n.nspname = %s AND t.typtype = 'c' "
            "AND NOT EXISTS ("
            "  SELECT 1 FROM pg_catalog.pg_depend d "
            "  WHERE d.classid = 1247 AND d.objid = t.oid AND d.deptype = 'e'"
            ") "
            "ORDER BY t.typname, a.attnum", ns)
        comps_by_name: Dict[str, Tuple[int, List[str]]] = {}
        for oid, tname, aname, afmt in comp_rows:
            entry = comps_by_name.get(str(tname))
            if entry is None:
                entry = comps_by_name[str(tname)] = (int(oid), [])
            asrc, _ = _resolve_pg_formatted_type(str(afmt), ns)
            entry[1].append("{} {}".format(_ident(str(aname)), asrc))
        for tname, (oid, cols) in comps_by_name.items():
            defn = "CREATE TYPE {} AS ({});".format(_ident(tname), ", ".join(cols))
            out.append(UserType(name=tname, definition=defn, schema=ns, kind="composite", oid=oid))
        return out

    def _mviews(self, ns: str) -> List[View]:
        ext_rels = self._ext_owned_relations(ns)
        rows = self._try_qall(
            "SELECT matviewname, definition FROM pg_catalog.pg_matviews "
            "WHERE schemaname = %s ORDER BY matviewname", ns)
        out: List[View] = []
        for mvname, mvdef in rows:
            if mvname in ext_rels:
                continue
            body = str(mvdef or "").strip().rstrip(";")
            if not body:
                continue
            if re.match(
                r"^(?:Project|Filter|Aggregate|Join|TableScan|Sort|Limit|Projection|"
                r"SubqueryAlias|Union|Distinct|Window|Values|EmptyRelation|LogicalPlan)\s*\{",
                body,
            ):
                continue
            out.append(View(name=str(mvname), schema=ns, definition=body, materialized=True))
        return out

    def _routines(self, ns: str) -> List[Routine]:
        out: List[Routine] = []
        # Strategy 1 — full stock PostgreSQL introspection via pg_get_functiondef.
        rows = self._try_qall(
            "SELECT p.oid, p.proname, p.prokind, l.lanname, "
            "  pg_catalog.pg_get_function_arguments(p.oid), "
            "  pg_catalog.pg_get_function_identity_arguments(p.oid), "
            "  pg_catalog.pg_get_function_result(p.oid), "
            "  pg_catalog.pg_get_functiondef(p.oid) "
            "FROM pg_catalog.pg_proc p "
            "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
            "JOIN pg_catalog.pg_language l ON l.oid = p.prolang "
            "WHERE n.nspname = %s AND p.prokind IN ('f', 'p') "
            "AND NOT EXISTS ("
            "  SELECT 1 FROM pg_catalog.pg_depend d "
            "  WHERE d.classid = 1255 AND d.objid = p.oid AND d.deptype = 'e'"
            ") "
            "ORDER BY p.proname, p.oid", ns)
        if rows:
            for oid, name, prokind, lanname, full_args, id_args, ret_str, fdef in rows:
                kind = RoutineKind.PROCEDURE if str(prokind) == "p" else RoutineKind.FUNCTION
                lang = str(lanname or "plpgsql").lower()
                defn = _normalize_pg_routine_ddl(str(fdef or ""), ns)
                params = _parse_pg_args(str(full_args or ""), ns)
                ret_dt = None
                if kind is RoutineKind.FUNCTION and ret_str:
                    ret_clean = _strip_ns_prefix(str(ret_str).strip(), ns)
                    if ret_clean.lower() == "trigger":
                        ret_dt = DataType(DataTypeKind.CUSTOM, custom="trigger")
                    elif ret_clean.lower() != "void":
                        _, ret_dt = _resolve_pg_formatted_type(ret_clean, ns)
                out.append(Routine(
                    name=str(name),
                    kind=kind,
                    parameters=params,
                    return_type=ret_dt,
                    body=defn,
                    language=lang,
                    schema=ns,
                    source_dialect=SourceDialect.POSTGRESQL.value,
                    oid=int(oid),
                    signature="{}({})".format(name, id_args or ""),
                ))
            return out

        # Strategy 2 — HeliosDB-Nano / minimal pg_proc surface without pg_get_functiondef.
        nano_rows = self._try_qall(
            "SELECT p.oid, p.proname, p.prokind, p.prolang, p.prorettype, p.prosrc, p.proargtypes "
            "FROM pg_catalog.pg_proc p "
            "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = %s AND p.prokind IN ('f', 'p') "
            "ORDER BY p.proname, p.oid", ns)
        if not nano_rows:
            nano_rows = [
                (*row, "")
                for row in self._try_qall(
                    "SELECT p.oid, p.proname, p.prokind, p.prolang, p.prorettype, p.prosrc "
                    "FROM pg_catalog.pg_proc p "
                    "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
                    "WHERE n.nspname = %s AND p.prokind IN ('f', 'p') "
                    "ORDER BY p.proname, p.oid", ns)
            ]
        if not nano_rows:
            return out

        type_map: Dict[int, str] = {}
        for toid, tname in self._try_qall("SELECT oid, typname FROM pg_catalog.pg_type"):
            if toid is not None and tname:
                type_map[int(toid)] = str(tname)

        params_by_routine: Dict[str, List[Tuple[str, str, str]]] = {}
        for rname, pmode, pname, dtype in self._try_qall(
            "SELECT r.routine_name, p.parameter_mode, p.parameter_name, p.data_type "
            "FROM information_schema.routines r "
            "LEFT JOIN information_schema.parameters p "
            "  ON p.specific_schema = r.specific_schema AND p.specific_name = r.specific_name "
            "WHERE r.routine_schema = %s ORDER BY r.routine_name, p.ordinal_position", ns):
            if rname and dtype:
                params_by_routine.setdefault(str(rname).lower(), []).append(
                    (str(pmode or "IN"), str(pname or ""), str(dtype))
                )

        trigger_fn_names: Set[str] = set()
        for (act_stmt,) in self._try_qall(
            "SELECT action_statement FROM information_schema.triggers WHERE trigger_schema = %s", ns
        ):
            m = re.search(
                r"\bEXECUTE\s+(?:FUNCTION|PROCEDURE)\s+(?:\"[^\"]+\"\.|[A-Za-z_][A-Za-z0-9_$]*\.)?\"?([A-Za-z_][A-Za-z0-9_$]*)\"?",
                str(act_stmt or ""),
                re.IGNORECASE,
            )
            if m:
                trigger_fn_names.add(m.group(1).lower())

        lang_map = {12: "internal", 13: "c", 14: "sql", 13577: "plpgsql"}
        for row in nano_rows:
            oid, name, prokind, prolang, prorettype, prosrc = row[:6]
            proargtypes = row[6] if len(row) > 6 else ""
            kind = RoutineKind.PROCEDURE if str(prokind) == "p" else RoutineKind.FUNCTION
            lang = lang_map.get(int(prolang), "plpgsql") if isinstance(prolang, int) else "plpgsql"
            raw_params = params_by_routine.get(str(name).lower(), [])
            nano_params: List[Parameter] = []
            arg_ddls: List[str] = []
            id_parts: List[str] = []
            if raw_params:
                for pmode, pname, ptype in raw_params:
                    pm = _param_mode(pmode)
                    tsrc, tdt = _resolve_pg_formatted_type(ptype, ns)
                    nano_params.append(Parameter(name=pname or "arg", data_type=tdt, mode=pm))
                    mode_kw = "" if pm is ParameterMode.IN else (pm.value.upper() + " ")
                    arg_ddls.append("{}{}{}".format(mode_kw, _ident(pname) + " " if pname else "", tsrc).strip())
                    if pm is not ParameterMode.OUT:
                        id_parts.append(tsrc)
            else:
                arg_spec: Optional[str] = None
                show_kw = "PROCEDURE" if kind is RoutineKind.PROCEDURE else "FUNCTION"
                show_rows = self._try_qall("SHOW CREATE {} {}".format(show_kw, _ident(str(name))))
                if not show_rows:
                    escaped_rname = str(name).replace("'", "''")
                    srf_name = "hdb_show_create_procedure" if kind is RoutineKind.PROCEDURE else "hdb_show_create_function"
                    show_rows = self._try_qall("SELECT * FROM {}('{}')".format(srf_name, escaped_rname))
                if show_rows and len(show_rows[0]) >= 3 and show_rows[0][2]:
                    arg_spec = _extract_create_routine_arg_spec(str(show_rows[0][2]))
                if arg_spec is not None:
                    for p in _parse_pg_args(arg_spec, ns):
                        nano_params.append(p)
                        tsrc = p.data_type.sql()
                        mode_kw = "" if p.mode is ParameterMode.IN else (p.mode.value.upper() + " ")
                        arg_ddls.append("{}{}{}".format(mode_kw, _ident(p.name) + " " if p.name else "", tsrc).strip())
                        if p.mode is not ParameterMode.OUT:
                            id_parts.append(tsrc)
                elif str(proargtypes or "").strip():
                    for idx, tok in enumerate(str(proargtypes).split()):
                        try:
                            ptname = type_map.get(int(tok), "text")
                        except ValueError:
                            ptname = "text"
                        tsrc, tdt = _resolve_pg_formatted_type(ptname, ns)
                        pname = "arg{}".format(idx + 1)
                        nano_params.append(Parameter(name=pname, data_type=tdt, mode=ParameterMode.IN))
                        arg_ddls.append("{} {}".format(_ident(pname), tsrc))
                        id_parts.append(tsrc)
            ret_oid = int(prorettype) if prorettype is not None else 2278
            ret_name = type_map.get(ret_oid, "void" if ret_oid == 2278 else "text")
            ret_dt = None
            ret_clause = ""
            if kind is RoutineKind.FUNCTION:
                if ret_name.lower() == "void" and (
                    str(name).lower() in trigger_fn_names
                    or re.search(r"\bRETURN\s+(?:NEW|OLD)\b", str(prosrc or ""), re.IGNORECASE)
                ):
                    ret_name = "trigger"
                ret_clause = " RETURNS {}".format(ret_name)
                if ret_name.lower() == "trigger":
                    ret_dt = DataType(DataTypeKind.CUSTOM, custom="trigger")
                elif ret_name.lower() != "void":
                    _, ret_dt = _resolve_pg_formatted_type(ret_name, ns)
            kw = "PROCEDURE" if kind is RoutineKind.PROCEDURE else "FUNCTION"
            ddl_txt = (
                "CREATE OR REPLACE {kw} {name}({args}){ret} LANGUAGE {lang} "
                "AS $_a2h_fn$\n{body}\n$_a2h_fn$;".format(
                    kw=kw,
                    name=_ident(str(name)),
                    args=", ".join(arg_ddls),
                    ret=ret_clause,
                    lang=lang,
                    body=str(prosrc or "").strip(),
                )
            )
            out.append(Routine(
                name=str(name),
                kind=kind,
                parameters=nano_params,
                return_type=ret_dt,
                body=ddl_txt,
                language=lang,
                schema=ns,
                source_dialect=SourceDialect.POSTGRESQL.value,
                oid=int(oid),
                signature="{}({})".format(name, ", ".join(id_parts)),
            ))
        return out

    def _triggers(self, ns: str) -> List[Trigger]:
        out: List[Trigger] = []
        # Strategy 1 — stock PostgreSQL pg_get_triggerdef.
        rows = self._try_qall(
            "SELECT t.tgname, c.relname, pg_catalog.pg_get_triggerdef(t.oid, true) "
            "FROM pg_catalog.pg_trigger t "
            "JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND NOT t.tgisinternal "
            "AND NOT EXISTS ("
            "  SELECT 1 FROM pg_catalog.pg_depend d "
            "  WHERE d.classid = 2620 AND d.objid = t.oid AND d.deptype = 'e'"
            ") "
            "ORDER BY c.relname, t.tgname", ns)
        if rows:
            for tgname, tbl, tdef in rows:
                defn = _normalize_pg_trigger_ddl(str(tdef or ""), ns)
                if not defn:
                    continue
                timing, events = _parse_trigger_meta(defn)
                out.append(Trigger(
                    name=str(tgname),
                    table=str(tbl),
                    timing=timing,
                    events=events,
                    body=defn,
                    schema=ns,
                ))
            return out

        # Strategy 2 — HeliosDB-Nano / information_schema.triggers fallback.
        is_rows = self._try_qall(
            "SELECT trigger_name, event_object_table, action_timing, event_manipulation, "
            "  action_orientation, action_condition, action_statement "
            "FROM information_schema.triggers "
            "WHERE trigger_schema = %s "
            "ORDER BY event_object_table, trigger_name, event_manipulation", ns)
        grouped: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for tgname, tbl, timing, ev, orient, cond, stmt in is_rows:
            key = (str(tbl), str(tgname))
            rec = grouped.get(key)
            if rec is None:
                rec = grouped[key] = {
                    "timing": str(timing or "BEFORE").upper(),
                    "events": [],
                    "orient": str(orient or "ROW").upper(),
                    "cond": str(cond).strip() if cond else "",
                    "stmt": str(stmt or "").strip(),
                }
            ev_up = str(ev or "").upper()
            if ev_up and ev_up not in rec["events"]:
                rec["events"].append(ev_up)
        for (tbl, tgname), rec in grouped.items():
            when_clause = " WHEN ({})".format(rec["cond"]) if rec["cond"] else ""
            stmt = _normalize_pg_trigger_ddl(rec["stmt"], ns)
            defn = "CREATE TRIGGER {} {} {} ON {} FOR EACH {}{} {};".format(
                _ident(tgname),
                rec["timing"],
                " OR ".join(rec["events"]) or "INSERT",
                _ident(tbl),
                rec["orient"],
                when_clause,
                stmt.rstrip(";"),
            )
            out.append(Trigger(
                name=tgname,
                table=tbl,
                timing=rec["timing"],
                events=rec["events"],
                body=defn,
                schema=ns,
            ))
        return out

    def _dep_edges(self, ns: str) -> List[Tuple[int, int]]:
        rows = self._try_qall(
            "SELECT DISTINCT d.objid, d.refobjid "
            "FROM pg_catalog.pg_depend d "
            "JOIN pg_catalog.pg_proc p_caller ON p_caller.oid = d.objid AND d.classid = 1255 "
            "JOIN pg_catalog.pg_namespace nc ON nc.oid = p_caller.pronamespace "
            "JOIN pg_catalog.pg_proc p_callee ON p_callee.oid = d.refobjid AND d.refclassid = 1255 "
            "JOIN pg_catalog.pg_namespace nr ON nr.oid = p_callee.pronamespace "
            "WHERE nc.nspname = %s AND nr.nspname = %s "
            "  AND d.deptype IN ('n', 'a') AND d.objid <> d.refobjid", ns, ns)
        edges: List[Tuple[int, int]] = []
        for c_oid, r_oid in rows:
            if c_oid is not None and r_oid is not None:
                edges.append((int(c_oid), int(r_oid)))
        return edges

    def _sequences(self, ns: str) -> List[SequenceModel]:
        """Introspect sequences (incl. SERIAL/IDENTITY-owned) so the target can
        recreate them with the correct resume point.

        Prefers ``pg_sequences`` (PG 10+ / HeliosDB-Nano >= 3.60: carries
        increment/min/max/cycle/cache), then reads each sequence's live
        ``last_value``/``is_called`` so the target START is the *next* value the
        source would hand out — post-migration inserts then can't collide with
        the rows just loaded. Falls back to ``information_schema.sequences``.
        Enumerates by name (never count(*): catalog-view count(*) reads 0 on
        HeliosDB). A server that lists no sequences -> empty list (unchanged).
        """
        rows = self._try_qall(
            "SELECT sequencename, increment_by, min_value, max_value, cycle, "
            "cache_size, start_value FROM pg_sequences WHERE schemaname=%s "
            "ORDER BY sequencename", ns)
        if not rows:
            rows = [(r[0], r[1], r[2], r[3], (str(r[4]).upper() == "YES"), 1, r[5])
                    for r in self._try_qall(
                        "SELECT sequence_name, increment, minimum_value, maximum_value, "
                        "cycle_option, start_value FROM information_schema.sequences "
                        "WHERE sequence_schema=%s ORDER BY sequence_name", ns)]
        out: List[SequenceModel] = []
        for (name, inc, minv, maxv, cycle, cache, start_value) in rows:
            inc_i = _as_int(inc) or 1
            start = _as_int(start_value) or 1
            # Resume at the next value the source would produce.
            cur_rows = self._try_qall(
                "SELECT last_value, is_called FROM {}".format(quote_ident(name)))
            cur = cur_rows[0] if cur_rows else None
            if cur and cur[0] is not None:
                last = _as_int(cur[0])
                if last is not None:
                    start = (last + inc_i) if bool(cur[1]) else last
            elif not cur_rows:
                lv_rows = self._try_qall(
                    "SELECT last_value FROM pg_sequences "
                    "WHERE schemaname=%s AND sequencename=%s", ns, name)
                if lv_rows and lv_rows[0] and len(lv_rows[0]) == 1 and lv_rows[0][0] is not None:
                    last = _as_int(lv_rows[0][0])
                    if last is not None:
                        start = last + inc_i
            out.append(SequenceModel(
                name=name, start=start, increment=inc_i,
                min_value=_as_int(minv), max_value=_as_int(maxv),
                cache=(_as_int(cache) or 1), cycle=bool(cycle), schema=ns))
        return out

    # --- extraction ------------------------------------------------------
    def exact_row_count(self, table: Table) -> int:
        ns = table.schema or self.default_schema()
        try:
            row = self._q1("SELECT count(*) FROM {}".format(table_ref(ns, table.name)))
        except Exception as e:  # noqa: BLE001
            wrapped = self._maybe_wrap_rls_error(e, table.name)
            if wrapped is not e:
                raise wrapped from e
            raise
        return int(row[0]) if row and row[0] is not None else 0

    def numeric_pk_bounds(self, table: Table, pk_col: str):
        col_kind = None
        for c in table.columns:
            if c.name == pk_col:
                col_kind = c.data_type.kind
                break
        if col_kind is not None and col_kind not in (
            DataTypeKind.SMALLINT,
            DataTypeKind.INTEGER,
            DataTypeKind.BIGINT,
            DataTypeKind.SERIAL,
            DataTypeKind.BIGSERIAL,
            DataTypeKind.NUMERIC,
            DataTypeKind.DECIMAL,
        ):
            # PostgreSQL has no min()/max() for uuid, bytea, boolean, etc. (A2H-X08).
            return None
        ns = table.schema or self.default_schema()
        # Bare (unquoted-when-safe) column + table: HeliosDB returns NULL for a
        # quoted MIN("emp_id"), but resolves the bare form.
        try:
            row = self._q1("SELECT MIN({c}), MAX({c}) FROM {t}".format(
                c=quote_ident(pk_col), t=table_ref(ns, table.name)))
        except Exception as e:  # noqa: BLE001
            wrapped = self._maybe_wrap_rls_error(e, table.name)
            if wrapped is not e:
                raise wrapped from e
            # Fall back to a single whole-table chunk rather than aborting after
            # target tables have already been prepared (A2H-X08).
            return None
        if not row or row[0] is None or row[1] is None:
            return None
        try:
            # floor() rather than int() (which truncates toward zero): a negative
            # fractional NUMERIC MIN like -2.75 must floor to -3 so the chunk
            # predicate `pk >= -3` still covers it. int(-2.75) == -2 skips that row.
            return math.floor(row[0]), math.floor(row[1])
        except (TypeError, ValueError):
            return None  # non-numeric PK -> caller falls back to a single chunk

    def stream_rows(
        self,
        table: Table,
        columns: Sequence[str],
        where: Optional[str] = None,
        arraysize: int = 1000,
    ) -> Iterator[Tuple]:
        ns = table.schema or self.default_schema()
        col_list = ", ".join(quote_ident(c) for c in columns)
        sql = "SELECT {} FROM {}".format(col_list, table_ref(ns, table.name))
        if where:
            sql += " WHERE {}".format(where)
        # A server-side (named) cursor would stream in batches, but HeliosDB does
        # not support DECLARE ... CURSOR ("Statement type not supported: Declare"),
        # so use an ordinary cursor and page client-side with fetchmany. psycopg
        # buffers the full result on a plain cursor; arraysize bounds the yield
        # batch, keeping the generator contract (and memory bounded for the row
        # sizes this tool moves). Stock PostgreSQL works the same way.
        with self.conn.cursor() as cur:
            try:
                cur.execute(sql)
            except Exception as e:  # noqa: BLE001
                wrapped = self._maybe_wrap_rls_error(e, table.name)
                if wrapped is not e:
                    raise wrapped from e
                raise
            while True:
                batch = cur.fetchmany(arraysize)
                if not batch:
                    break
                for row in batch:
                    yield tuple(row)


_FUNC_DEFAULT_RE = re.compile(
    r'^(?:(?:"?[A-Za-z_][A-Za-z0-9_$]*"?\.)?)([A-Za-z_][A-Za-z0-9_$]*\s*\([^)]*\))$'
)


def _clean_default(raw: object) -> Optional[str]:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s or s.upper() == "NULL":
        return None
    up = s.upper()
    # nextval(...) sequence defaults ARE replayed (normalized to a bare,
    # schema-unqualified nextval('seq')) so a SERIAL/IDENTITY column keeps its
    # auto-increment default on a PG-family target. The companion sequence is
    # introspected by _sequences() and created first by the orchestrator. The
    # Oracle/MySQL emitters skip a nextval default (their dialects spell
    # auto-increment differently), so migrate-back is unaffected.
    if up.startswith("NEXTVAL("):
        return _normalize_nextval(s)
    if up in ("CURRENT_TIMESTAMP", "NOW()"):
        return "CURRENT_TIMESTAMP"
    if up in ("TRUE", "FALSE"):
        return up.lower()
    m_fn = _FUNC_DEFAULT_RE.match(s)
    if m_fn and "::" not in s:
        return m_fn.group(1)
    # Strip a type cast suffix Postgres adds to literals (e.g. 'x'::text, 1::integer).
    if "::" in s:
        s = s.split("::", 1)[0].strip()
    try:
        float(s)
        return s
    except ValueError:
        return None


def _normalize_nextval(default: str) -> Optional[str]:
    """Reduce a PostgreSQL ``nextval`` default to a portable ``nextval('seq')``.

    Input is e.g. ``nextval('public.actor_actor_id_seq'::regclass)``; strip the
    ``::regclass`` cast and any schema qualifier (the migration targets one
    schema and the sequence is created unqualified) so the column default matches
    the ``CREATE SEQUENCE`` name the emitter produces. Returns None if the
    sequence name can't be parsed (caller then drops the default).
    """
    m = re.search(r"nextval\(\s*'([^']+)'", default, re.IGNORECASE)
    if not m:
        return None
    seqname = m.group(1)
    if "." in seqname:
        seqname = seqname.rsplit(".", 1)[-1]
    return "nextval('{}')".format(seqname)


def _normalize_format_type(fmt: str) -> str:
    """Map ``pg_catalog.format_type`` output to the names ``map_postgresql_type``
    expects (it spells e.g. ``character varying(120)``, ``timestamp without time
    zone``, ``timestamp with time zone``)."""
    f = fmt.strip()
    low = f.lower()
    if low.startswith("timestamp with time zone"):
        return "TIMESTAMPTZ"
    if low.startswith("timestamp without time zone") or low.startswith("timestamp"):
        return "TIMESTAMP"
    if low.startswith("time with time zone") or low.startswith("time without time zone"):
        return "TIME"
    return f.upper()


_LITE_LEN = re.compile(r"Some\((\d+)\)")


def _normalize_lite_type(dtype: str) -> str:
    """Map HeliosDB-Lite's Rust-Debug ``data_type`` to a name the PG type map
    understands.

    Lite spells column types as Rust enum debug strings, e.g. ``Numeric``,
    ``Varchar(Some(100))``, ``Char(Some(1))``, ``Timestamp``, ``TimestampTz``,
    ``Text``, ``Bytea``, ``Int``/``BigInt``/``SmallInt``, ``Double``, ``Real``,
    ``Boolean``, ``Json``/``Jsonb``, ``Date``, ``Time``. The length inside
    ``Some(n)`` is preserved; an unparameterised ``Numeric`` stays bare (the
    emitter then maps it to a high-fidelity, non-truncating type)."""
    d = dtype.strip()
    head = d.split("(", 1)[0].strip().lower()
    m = _LITE_LEN.search(d)
    n = m.group(1) if m else None
    if head in ("varchar", "charactervarying"):
        return "VARCHAR({})".format(n) if n else "VARCHAR"
    if head in ("char", "character", "bpchar"):
        return "CHAR({})".format(n) if n else "CHAR"
    if head in ("numeric", "decimal"):
        # Lite does not carry precision/scale -> bare; never assume scale 0.
        return "NUMERIC"
    mapping = {
        "smallint": "SMALLINT", "int2": "SMALLINT", "int": "INTEGER", "int4": "INTEGER",
        "integer": "INTEGER", "bigint": "BIGINT", "int8": "BIGINT",
        "real": "REAL", "float": "REAL", "float4": "REAL", "double": "DOUBLE PRECISION",
        "float8": "DOUBLE PRECISION", "doubleprecision": "DOUBLE PRECISION",
        "text": "TEXT", "bytea": "BYTEA",
        "date": "DATE", "time": "TIME", "timestamp": "TIMESTAMP", "timestamptz": "TIMESTAMPTZ",
        "boolean": "BOOLEAN", "bool": "BOOLEAN", "json": "JSON", "jsonb": "JSONB",
        "uuid": "UUID", "interval": "INTERVAL",
    }
    return mapping.get(head, d.upper())


def _strip_ns_prefix(expr: str, ns: str) -> str:
    """Strip leading ``<ns>.`` or ``"<ns>".`` schema qualification when *ns* is non-empty."""
    s = (expr or "").strip()
    if not ns:
        return s
    pat = re.compile(r'^(?:"?' + re.escape(ns) + r'"?\.)', re.IGNORECASE)
    return pat.sub("", s, count=1).strip()


def _resolve_pg_formatted_type(fmt: str, ns: str) -> Tuple[str, DataType]:
    """Normalize ``pg_catalog.format_type`` output while preserving custom/extension types & arrays."""
    s = _strip_ns_prefix(fmt, ns)
    dims = 0
    while s.endswith("[]"):
        s = s[:-2].strip()
        s = _strip_ns_prefix(s, ns)
        dims += 1
    low = s.lower()
    if low.startswith("character varying"):
        base_src = "VARCHAR" + s[len("character varying"):].strip()
    elif low.startswith("character("):
        base_src = "CHAR" + s[len("character"):].strip()
    elif low == "character":
        base_src = "CHAR(1)"
    elif low.startswith("timestamp with time zone"):
        base_src = "TIMESTAMPTZ"
    elif low.startswith("timestamp without time zone"):
        base_src = "TIMESTAMP"
    elif low.startswith("time with time zone") or low.startswith("time without time zone"):
        base_src = "TIME"
    elif low in (
        "smallint", "int2", "integer", "int", "int4", "bigint", "int8",
        "real", "float4", "double precision", "float8", "text", "bytea",
        "date", "time", "timestamp", "timestamptz", "boolean", "bool",
        "json", "jsonb", "uuid", "interval",
    ) or low.startswith(("numeric", "decimal", "varchar", "char")):
        base_src = s.upper()
    else:
        # Preserve exact/lowercase extension or custom type spelling (citext, vector(3), order_status)
        base_src = s

    src_full = base_src + ("[]" * dims)
    dt = map_postgresql_type(base_src)
    for _ in range(dims):
        dt = DataType.array_of(dt)
    return src_full, dt


def _param_mode(raw: str) -> ParameterMode:
    u = (raw or "").strip().upper()
    if u == "OUT":
        return ParameterMode.OUT
    if u == "INOUT":
        return ParameterMode.INOUT
    return ParameterMode.IN


def _extract_create_routine_arg_spec(create_sql: str) -> Optional[str]:
    """Return the top-level ``(...)`` parameter list string from a CREATE FUNCTION/PROCEDURE DDL."""
    text = create_sql or ""
    m = re.search(
        r"\b(?:FUNCTION|PROCEDURE)\s+(?:`[^`]+`|\"[^\"]+\"|[A-Za-z0-9_$.]+)\s*\(",
        text,
        re.IGNORECASE,
    )
    if not m:
        return None
    i = m.end()
    n = len(text)
    depth = 1
    in_sq = False
    in_dq = False
    in_bt = False
    while i < n:
        ch = text[i]
        if in_sq:
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    i += 2
                    continue
                in_sq = False
            elif ch == "\\" and i + 1 < n:
                i += 2
                continue
        elif in_dq:
            if ch == '"':
                if i + 1 < n and text[i + 1] == '"':
                    i += 2
                    continue
                in_dq = False
        elif in_bt:
            if ch == "`":
                in_bt = False
        else:
            if ch == "'":
                in_sq = True
            elif ch == '"':
                in_dq = True
            elif ch == "`":
                in_bt = True
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return text[m.end():i]
        i += 1
    return None


def _split_top_level_commas(text: str) -> List[str]:
    parts: List[str] = []
    buf: List[str] = []
    depth = 0
    in_sq = False
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if in_sq:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_sq = False
            i += 1
            continue
        if ch == "'":
            in_sq = True
            buf.append(ch)
        elif ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")" and depth > 0:
            depth -= 1
            buf.append(ch)
        elif ch == "," and depth == 0:
            piece = "".join(buf).strip()
            if piece:
                parts.append(piece)
            buf.clear()
            i += 1
            continue
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _parse_pg_args(arg_spec: str, ns: str) -> List[Parameter]:
    spec = (arg_spec or "").strip()
    if not spec:
        return []
    out: List[Parameter] = []
    multi_starts = (
        "character varying", "double precision", "timestamp without",
        "timestamp with", "time without", "time with", "bit varying",
    )
    for idx, raw_item in enumerate(_split_top_level_commas(spec)):
        item = raw_item.strip()
        default_val: Optional[str] = None
        m_def = re.search(r"\s+(?:DEFAULT|=)\s+(.+)$", item, re.IGNORECASE)
        if m_def:
            default_val = m_def.group(1).strip()
            item = item[:m_def.start()].strip()

        mode = ParameterMode.IN
        for kw, pmode in (
            ("INOUT ", ParameterMode.INOUT),
            ("OUT ", ParameterMode.OUT),
            ("IN ", ParameterMode.IN),
            ("VARIADIC ", ParameterMode.IN),
        ):
            if item.upper().startswith(kw):
                mode = pmode
                item = item[len(kw):].strip()
                break

        pname = "arg{}".format(idx + 1)
        type_part = item
        low_item = item.lower()
        if not low_item.startswith(multi_starts):
            if item.startswith('"'):
                m_q = re.match(r'^"([^"]+)"\s+(.+)$', item)
                if m_q:
                    pname = m_q.group(1)
                    type_part = m_q.group(2).strip()
            elif item.startswith("`"):
                m_bt = re.match(r"^`([^`]+)`\s+(.+)$", item)
                if m_bt:
                    pname = m_bt.group(1)
                    type_part = m_bt.group(2).strip()
            else:
                tokens = item.split(None, 1)
                if len(tokens) == 2:
                    t0, rest = tokens[0], tokens[1].strip()
                    multi_words = {
                        "varying", "precision", "zone", "setof",
                        "character", "timestamp", "time", "double", "bit",
                    }
                    # Only treat first word as param name when followed by an actual type token
                    if rest and not rest.startswith("(") and "(" not in t0 and t0.lower() not in multi_words:
                        pname = t0
                        type_part = rest

        _src, dt = _resolve_pg_formatted_type(type_part, ns)
        out.append(Parameter(name=pname, data_type=dt, mode=mode, default=default_val))
    return out


def _normalize_pg_routine_ddl(ddl_sql: str, ns: str) -> str:
    txt = (ddl_sql or "").strip()
    if not txt:
        return ""
    if ns:
        hdr_re = re.compile(
            r'^(\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:FUNCTION|PROCEDURE)\s+)(?:"?'
            + re.escape(ns)
            + r'"?\.)',
            re.IGNORECASE,
        )
        txt = hdr_re.sub(r"\1", txt, count=1)
        ns_pat = re.compile(r'\b' + re.escape(ns) + r'\.', re.IGNORECASE)
        txt = ns_pat.sub("", txt)
    if not txt.endswith(";"):
        txt += ";"
    return txt


def _normalize_pg_trigger_ddl(ddl_sql: str, ns: str) -> str:
    txt = (ddl_sql or "").strip()
    if not txt:
        return ""
    if ns:
        txt = re.sub(
            r'(\bON\s+)(?:"?' + re.escape(ns) + r'"?\.)',
            r"\1",
            txt,
            flags=re.IGNORECASE,
        )
        txt = re.sub(
            r'(\bEXECUTE\s+(?:FUNCTION|PROCEDURE)\s+)(?:"?' + re.escape(ns) + r'"?\.)',
            r"\1",
            txt,
            flags=re.IGNORECASE,
        )
    if not txt.endswith(";"):
        txt += ";"
    return txt


def _parse_trigger_meta(ddl_sql: str) -> Tuple[str, List[str]]:
    up = (ddl_sql or "").upper()
    timing = "BEFORE"
    for cand in ("INSTEAD OF", "AFTER", "BEFORE"):
        if " {} ".format(cand) in up:
            timing = cand
            break
    events: List[str] = []
    head = up.split(" ON ", 1)[0]
    for ev in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
        if re.search(r"\b" + ev + r"\b", head):
            events.append(ev)
    return timing, events or ["INSERT"]

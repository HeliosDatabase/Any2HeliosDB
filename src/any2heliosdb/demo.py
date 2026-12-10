"""Zero-setup 15-second live migration showcase (``a2h demo``).

Seeds a realistic multi-table SaaS SQLite database inside a workspace
directory and runs the complete Any2HeliosDB pipeline:
  assess (HTML + sharding preview) -> export (DDL + proxy.toml) -> migrate ->
  test / test-count / test-data -> live CDC cycle (I/U/D) -> diff -> app-impact.

Targets:
  * An explicit PostgreSQL / HeliosDB-Nano / HeliosProxy URL (``--target-dsn``), OR
  * Embedded HeliosDB-Nano (``heliosdb_nano`` wheel, writes ``target.nano``), OR
  * A built-in zero-dependency offline target harness so ``pipx run any2heliosdb demo``
    completes cleanly even on a bare laptop with zero external servers.
"""
from __future__ import annotations

import datetime as _dt
import importlib.util
import json
import os
import re
import shutil
import sqlite3
import tempfile
import time
import urllib.parse
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from .constants import Edition, SourceDialect, TargetDriverKind
from .core.identifiers import quote_ident, quote_table
from .target.base import CapabilityMatrix, TargetDriver, TargetDsn


class _DemoTargetDriver(TargetDriver):
    """Offline SQLite-backed TargetDriver harness for zero-dep ``a2h demo`` runs."""

    dialect = "postgres"

    def __init__(self, dsn: TargetDsn) -> None:
        super().__init__(dsn)
        self._conn: Optional[sqlite3.Connection] = None
        self._col_kinds: Dict[str, List[str]] = {}
        self._in_tx: bool = False

    def connect(self) -> None:
        path = self.dsn.dbname or ":memory:"
        self._conn = sqlite3.connect(path)

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    def server_banner(self) -> str:
        return "Any2HeliosDB Offline Demo Target (SQLite {})".format(sqlite3.sqlite_version)

    def probe_capabilities(self) -> CapabilityMatrix:
        self.capabilities = CapabilityMatrix(
            edition=Edition.POSTGRES,
            server_version=self.server_banner(),
            raw_banner=self.server_banner(),
            copy_from_stdin=False,
            concurrent_writes=False,
            multi_statement_txn=True,
            on_conflict=True,
            enforces_check=True,
            enforces_fk=True,
        )
        return self.capabilities

    def _translate_ddl(self, sql: str) -> Optional[str]:
        s = sql.strip()
        up = s.rstrip(";").strip().upper()
        if up in ("BEGIN", "COMMIT", "ROLLBACK"):
            return None
        if up.startswith("ALTER TABLE ") and "ADD CONSTRAINT" in up and "FOREIGN KEY" in up:
            return None
        if up.startswith(("DROP SEQUENCE", "CREATE SEQUENCE")):
            return None
        s = re.sub(r"\s+CASCADE\s*;?\s*$", "", s, flags=re.IGNORECASE)
        s = re.sub(r"E'\\{1,2}x([0-9a-fA-F]*)'::bytea", r"X'\1'", s)
        return s

    def execute(self, sql: str, params: Optional[Sequence[object]] = None) -> None:
        assert self._conn is not None
        raw_up = sql.strip().rstrip(";").strip().upper()
        if raw_up == "BEGIN":
            self.begin()
            return
        if raw_up == "COMMIT":
            self.commit()
            return
        if raw_up == "ROLLBACK":
            self.rollback()
            return
        translated = self._translate_ddl(sql)
        if translated is None:
            return
        qsql = translated.replace("%s", "?")
        qparams = [self._encode_val(v) for v in params] if params else []
        self._conn.execute(qsql, qparams)
        if not self._in_tx:
            self._conn.commit()
        if qsql.upper().startswith("CREATE TABLE "):
            self._record_table_types(qsql)

    def _record_table_types(self, ddl_sql: str) -> None:
        assert self._conn is not None
        m = re.match(r"^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(\"[^\"]+\"|\S+)", ddl_sql, re.IGNORECASE)
        if not m:
            return
        raw_tbl = m.group(1).strip('"').lower()
        cur = self._conn.execute('PRAGMA table_info("{}")'.format(raw_tbl.replace('"', '""')))
        self._col_kinds[raw_tbl] = [str(r[2] or "").upper() for r in cur.fetchall()]

    def _encode_val(self, v: object) -> object:
        if isinstance(v, bool):
            return 1 if v else 0
        if isinstance(v, Decimal):
            return str(v)
        if isinstance(v, _dt.datetime):
            return v.isoformat(sep=" ")
        if isinstance(v, _dt.date):
            return v.isoformat()
        return v

    def _decode_row(self, row: Tuple[Any, ...], kinds: Sequence[str]) -> Tuple[Any, ...]:
        if not kinds or len(kinds) != len(row):
            return row
        out = list(row)
        for i, k in enumerate(kinds):
            v = out[i]
            if v is None:
                continue
            if "BOOL" in k:
                out[i] = bool(v)
            elif k == "DATE" and isinstance(v, str):
                try:
                    out[i] = _dt.date.fromisoformat(v[:10])
                except ValueError:
                    pass
            elif "TIMESTAMP" in k and isinstance(v, str):
                try:
                    out[i] = _dt.datetime.fromisoformat(v)
                except ValueError:
                    pass
            elif ("NUMERIC" in k or "DECIMAL" in k) and not isinstance(v, Decimal):
                out[i] = Decimal(str(v))
        return tuple(out)

    def query(self, sql: str, params: Optional[Sequence[object]] = None) -> List[Tuple]:
        assert self._conn is not None
        qsql = sql.replace("%s", "?")
        qparams = [self._encode_val(v) for v in params] if params else []
        cur = self._conn.execute(qsql, qparams)
        rows = list(cur.fetchall())
        if re.search(r"\bcount\s*\(", qsql, re.IGNORECASE):
            return [tuple(r) for r in rows]
        m = re.search(r"\bFROM\s+(\"[^\"]+\"|[A-Za-z_][A-Za-z0-9_]*)", qsql, re.IGNORECASE)
        if m:
            tname = m.group(1).strip('"').lower()
            if tname not in self._col_kinds:
                info_cur = self._conn.execute('PRAGMA table_info("{}")'.format(tname.replace('"', '""')))
                cols_meta = [str(r[2] or "").upper() for r in info_cur.fetchall()]
                if cols_meta:
                    self._col_kinds[tname] = cols_meta
            kinds = self._col_kinds.get(tname, ())
            if kinds:
                return [self._decode_row(tuple(r), kinds) for r in rows]
        return [tuple(r) for r in rows]

    def describe_columns(self, target_table: str) -> List[str]:
        assert self._conn is not None
        t = target_table.strip('"').split(".")[-1]
        cur = self._conn.execute('PRAGMA table_info("{}")'.format(t.replace('"', '""')))
        cols = [str(r[1]) for r in cur.fetchall()]
        if not cols:
            raise RuntimeError("table {} does not exist".format(target_table))
        return cols

    def ping(self) -> None:
        assert self._conn is not None
        self._conn.execute("SELECT 1")

    def begin(self) -> None:
        assert self._conn is not None
        if not self._conn.in_transaction:
            self._conn.execute("BEGIN")
        self._in_tx = True

    def commit(self) -> None:
        assert self._conn is not None
        self._conn.commit()
        self._in_tx = False

    def rollback(self) -> None:
        assert self._conn is not None
        self._conn.rollback()
        self._in_tx = False

    def insert_rows(
        self,
        target_table: str,
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
        on_conflict_do_nothing: bool = False,
    ) -> int:
        assert self._conn is not None
        qt = quote_table(target_table)
        cols = ", ".join(quote_ident(c) for c in columns)
        qs = ", ".join("?" for _ in columns)
        verb = "INSERT OR IGNORE INTO" if on_conflict_do_nothing else "INSERT INTO"
        stmt = "{} {} ({}) VALUES ({})".format(verb, qt, cols, qs)
        data = [[self._encode_val(v) for v in r] for r in rows]
        self._conn.executemany(stmt, data)
        if not self._in_tx:
            self._conn.commit()
        return len(data)

    def copy_rows(self, target_table: str, columns: Sequence[str], rows: Iterable[Sequence[object]]) -> int:
        return self.insert_rows(target_table, columns, rows)

    def load_range(
        self,
        target_table: str,
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
        where: Optional[str] = None,
        use_copy: bool = True,
    ) -> int:
        assert self._conn is not None
        del_sql = "DELETE FROM {}{}".format(
            quote_table(target_table), " WHERE {}".format(where) if where else ""
        )
        self._conn.execute(del_sql)
        return self.insert_rows(target_table, columns, rows)

    def upsert(self, target_table: str, key_cols: Sequence[str], columns: Sequence[str], rows: Iterable[Sequence[object]]) -> int:
        assert self._conn is not None
        data = [[self._encode_val(v) for v in r] for r in rows]
        if not data:
            return 0
        qt = quote_table(target_table)
        cols = ", ".join(quote_ident(c) for c in columns)
        qs = ", ".join("?" for _ in columns)
        pk_sql = ", ".join(quote_ident(c) for c in key_cols)
        key_set = set(key_cols)
        non_pk = [c for c in columns if c not in key_set]
        if non_pk:
            sets = ", ".join("{0} = excluded.{0}".format(quote_ident(c)) for c in non_pk)
            stmt = "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}".format(
                qt, cols, qs, pk_sql, sets
            )
        else:
            stmt = "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING".format(
                qt, cols, qs, pk_sql
            )
        self._conn.executemany(stmt, data)
        if not self._in_tx:
            self._conn.commit()
        return len(data)

    def update_columns(self, target_table: str, key_cols: Sequence[str], set_cols: Sequence[str], rows: Iterable[Sequence[object]]) -> int:
        assert self._conn is not None
        set_cols_list = list(set_cols)
        key_cols_list = list(key_cols)
        if not set_cols_list:
            return 0
        qt = quote_table(target_table)
        sets = ", ".join("{} = ?".format(quote_ident(c)) for c in set_cols_list)
        where = " AND ".join("{} = ?".format(quote_ident(c)) for c in key_cols_list)
        stmt = "UPDATE {} SET {} WHERE {}".format(qt, sets, where)
        matched = 0
        for row in rows:
            cur = self._conn.execute(stmt, [self._encode_val(v) for v in row])
            if cur.rowcount and cur.rowcount > 0:
                matched += cur.rowcount
        if not self._in_tx:
            self._conn.commit()
        return matched

    def delete_keys(self, target_table: str, key_cols: Sequence[str], keys: Iterable[Sequence[object]]) -> int:
        assert self._conn is not None
        key_cols_list = list(key_cols)
        qt = quote_table(target_table)
        where = " AND ".join("{} = ?".format(quote_ident(c)) for c in key_cols_list)
        stmt = "DELETE FROM {} WHERE {}".format(qt, where)
        deleted = 0
        for key in keys:
            cur = self._conn.execute(stmt, [self._encode_val(v) for v in key])
            if cur.rowcount and cur.rowcount > 0:
                deleted += cur.rowcount
        if not self._in_tx:
            self._conn.commit()
        return deleted

    def truncate(self, target_table: str) -> None:
        self.execute("DELETE FROM {}".format(quote_table(target_table)))


def seed_demo_sqlite(db_path: str) -> None:
    """Create a realistic SaaS SQLite database (~250 rows across 4 tables)."""
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(
            """
            PRAGMA foreign_keys = ON;
            CREATE TABLE currencies (
                code TEXT PRIMARY KEY,
                name VARCHAR(64) NOT NULL,
                rate_usd NUMERIC(10, 4) NOT NULL
            );
            CREATE TABLE organizations (
                tenant_id INTEGER PRIMARY KEY,
                slug VARCHAR(64) NOT NULL UNIQUE,
                plan VARCHAR(24) NOT NULL,
                active BOOLEAN NOT NULL
            );
            CREATE TABLE orders (
                order_id INTEGER PRIMARY KEY,
                tenant_id INTEGER NOT NULL REFERENCES organizations(tenant_id),
                currency_code TEXT NOT NULL REFERENCES currencies(code),
                customer_email VARCHAR(120) NOT NULL,
                amount NUMERIC(12, 2) NOT NULL,
                paid BOOLEAN NOT NULL,
                created_at TIMESTAMP NOT NULL,
                payload BLOB
            );
            CREATE TABLE order_items (
                item_id INTEGER PRIMARY KEY,
                order_id INTEGER NOT NULL REFERENCES orders(order_id),
                tenant_id INTEGER NOT NULL REFERENCES organizations(tenant_id),
                sku VARCHAR(40) NOT NULL,
                qty INTEGER NOT NULL
            );
            CREATE VIEW active_org_revenue AS
            SELECT o.tenant_id, COUNT(*) AS order_count, SUM(o.amount) AS total_amount
            FROM orders o
            JOIN organizations g ON g.tenant_id = o.tenant_id
            WHERE g.active = 1
            GROUP BY o.tenant_id;
            """
        )
        currencies = [
            ("USD", "US Dollar", "1.0000"),
            ("EUR", "Euro", "1.0850"),
            ("GBP", "British Pound", "1.2700"),
            ("JPY", "Japanese Yen", "0.0067"),
        ]
        conn.executemany("INSERT INTO currencies VALUES (?, ?, ?)", currencies)

        orgs = [
            (i, "org-{}".format(i), "enterprise" if i % 2 == 0 else "pro", 1 if i != 5 else 0)
            for i in range(1, 11)
        ]
        conn.executemany("INSERT INTO organizations VALUES (?, ?, ?, ?)", orgs)

        orders = []
        items = []
        ccodes = ("USD", "EUR", "GBP", "JPY")
        for oid in range(1, 101):
            tid = ((oid - 1) % 10) + 1
            cc = ccodes[oid % len(ccodes)]
            email = "buyer{}@acme{}.example.com".format(oid, tid)
            amt = "{:.2f}".format(19.95 + (oid * 3.5))
            paid = 1 if oid % 5 != 0 else 0
            ts = "2026-10-{:02d} 12:{:02d}:00".format(((oid - 1) % 28) + 1, oid % 60)
            blob = b"\x00\x01demo" if oid % 4 == 0 else b""
            orders.append((oid, tid, cc, email, amt, paid, ts, blob))
            items.append((oid * 2 - 1, oid, tid, "SKU-{}".format(oid % 12), (oid % 4) + 1))
            items.append((oid * 2, oid, tid, "SKU-ADDON-{}".format(oid % 5), 1))
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?, ?)", orders)
        conn.executemany("INSERT INTO order_items VALUES (?, ?, ?, ?, ?)", items)
        conn.commit()
    finally:
        conn.close()


def mutate_demo_sqlite_cdc(db_path: str) -> Dict[str, int]:
    """Apply realistic live OLTP INSERT / UPDATE / DELETE mutations for demo CDC."""
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            "INSERT INTO orders (order_id, tenant_id, currency_code, customer_email, amount, paid, created_at, payload) "
            "VALUES (101, 1, 'USD', 'cdc101@acme1.example.com', '49.95', 1, '2026-11-01 09:00:00', X'CAFE'), "
            "(102, 2, 'EUR', 'cdc102@acme2.example.com', '129.50', 0, '2026-11-01 09:05:00', X'')"
        )
        conn.execute(
            "INSERT INTO order_items (item_id, order_id, tenant_id, sku, qty) VALUES "
            "(201, 101, 1, 'SKU-CDC-1', 2), "
            "(202, 102, 2, 'SKU-CDC-2', 3)"
        )
        conn.execute(
            "UPDATE orders SET paid = 1, amount = '99.95' WHERE order_id = 5"
        )
        conn.execute("DELETE FROM order_items WHERE item_id = 2")
        conn.commit()
        return {"inserts": 4, "updates": 1, "deletes": 1}
    finally:
        conn.close()


def _parse_pg_url(url: str) -> Dict[str, Any]:
    u = urllib.parse.urlparse(url)
    return {
        "host": u.hostname or "127.0.0.1",
        "port": u.port or 5432,
        "dbname": (u.path or "/postgres").lstrip("/") or "postgres",
        "user": urllib.parse.unquote(u.username or "postgres"),
        "password": urllib.parse.unquote(u.password or "") or None,
    }


def run_demo(
    target_url: Optional[str] = None,
    work_dir: Optional[str] = None,
    keep: bool = False,
) -> Dict[str, Any]:
    """Execute the end-to-end zero-setup live migration showcase and return metrics."""
    from .assess import render
    from .assess.impact import build_app_impact
    from .assess.report import build_report
    from .assess.sharding import recommend_sharding, render_proxy_toml
    from .cdc.engine import run_extract, run_replicat
    from .config.model import Options, ProjectConfig, SourceConfig, TargetConfig
    from .config.store import build_source_adapter, build_target_driver, build_type_registry
    from .core.export import build_ddl
    from .core.orchestrator import migrate as run_migrate
    from .validate.counts import run_test_count
    from .validate.data import run_test_data
    from .validate.diff import run_diff
    from .validate.structure import run_test

    t0 = time.monotonic()
    auto_dir = work_dir is None
    wdir = os.path.abspath(work_dir) if work_dir else tempfile.mkdtemp(prefix="a2h_demo_")
    os.makedirs(wdir, exist_ok=True)
    db_path = os.path.join(wdir, "saas_source.sqlite")
    out_dir = os.path.join(wdir, "migration_output")
    os.makedirs(out_dir, exist_ok=True)
    steps: List[Dict[str, Any]] = []

    target_mode = "offline_harness"
    try:
        seed_demo_sqlite(db_path)
        src_cfg = SourceConfig(dialect=SourceDialect.SQLITE, host="local", port=0, database=db_path)

        has_nano_emb = importlib.util.find_spec("heliosdb_nano") is not None
        if target_url:
            pg = _parse_pg_url(target_url)
            tgt_cfg = TargetConfig(
                driver=TargetDriverKind.PSYCOPG,
                host=pg["host"],
                port=pg["port"],
                dbname=pg["dbname"],
                user=pg["user"],
                password=pg["password"],
            )
            target_mode = "pg_wire"
        elif has_nano_emb:
            tgt_cfg = TargetConfig(
                driver=TargetDriverKind.NANO_EMBEDDED,
                host="local",
                port=0,
                dbname=os.path.join(wdir, "target.nano"),
                user="",
            )
            target_mode = "nano_embedded"
        else:
            tgt_cfg = TargetConfig(
                driver=TargetDriverKind.PSYCOPG,
                host="local",
                port=0,
                dbname=os.path.join(wdir, "demo_target.sqlite"),
                user="demo",
            )

        cfg = ProjectConfig(
            source=src_cfg,
            target=tgt_cfg,
            options=Options(
                output_dir=out_dir,
                parallelism=1,
                drop_existing=True,
                prefer_copy=(target_mode == "pg_wire"),
            ),
        )

        def _make_target() -> TargetDriver:
            return (
                build_target_driver(cfg)
                if target_mode in ("pg_wire", "nano_embedded")
                else _DemoTargetDriver(cfg.target.to_dsn())
            )

        report_html_path = os.path.join(out_dir, "report.html")
        schema_sql_path = os.path.join(out_dir, "schema.sql")
        proxy_toml_path = os.path.join(out_dir, "proxy.toml")
        impact_json_path = os.path.join(out_dir, "migration_impact.json")

        src = build_source_adapter(cfg)
        tgt = _make_target()
        src.connect()
        try:
            tgt.connect()
        except Exception:
            src.close()
            raise

        try:
            s0 = time.monotonic()
            schema = src.introspect_schema()
            reg = build_type_registry(cfg)
            plan = recommend_sharding(schema, shards=3, row_counts={"currencies": 4})
            rep = build_report(schema, reg, edition=Edition.NANO)
            rep.sharding_plan = plan.to_dict()

            with open(report_html_path, "w") as f:
                f.write(render.render_html(rep))
            with open(schema_sql_path, "w") as f:
                f.write(build_ddl(cfg, schema))
            with open(proxy_toml_path, "w") as f:
                f.write(render_proxy_toml(plan))
            impact = build_app_impact(cfg, schema, reg)
            with open(impact_json_path, "w") as f:
                json.dump(impact, f, indent=2)
            steps.append({
                "step": "assess_and_export",
                "ok": True,
                "ms": round((time.monotonic() - s0) * 1000, 1),
                "detail": "readiness={}% tables={}".format(rep.readiness_pct, len(schema.tables)),
            })

            s1 = time.monotonic()
            stats = run_migrate(
                src,
                tgt,
                drop_existing=True,
                prefer_copy=(target_mode == "pg_wire"),
                batch_size=500,
                parallelism=1,
            )
            steps.append({
                "step": "migrate",
                "ok": stats.failed_chunks == 0,
                "ms": round((time.monotonic() - s1) * 1000, 1),
                "detail": "{} rows loaded (mode={})".format(stats.total_rows, stats.load_mode),
            })

            s2 = time.monotonic()
            test_res = run_test(schema, tgt, False)
            count_res = run_test_count(src, tgt, schema.tables, False)
            data_passed = True
            for tbl in schema.tables:
                dres = run_test_data(src, tgt, tbl, sample_rows=0, preserve_case=False)
                data_passed = data_passed and dres.passed
            steps.append({
                "step": "validate_initial",
                "ok": bool(test_res.passed and count_res.passed and data_passed),
                "ms": round((time.monotonic() - s2) * 1000, 1),
                "detail": "test={} count={} data={}".format(
                    test_res.passed, count_res.passed, data_passed
                ),
            })
        finally:
            src.close()
            tgt.close()

        s3 = time.monotonic()
        run_extract(cfg, "demo_cdc")
        run_replicat(
            cfg,
            "demo_cdc",
            target_driver=_make_target() if target_mode == "offline_harness" else None,
        )
        mutations = mutate_demo_sqlite_cdc(db_path)
        ext_inc = run_extract(cfg, "demo_cdc")
        rep_inc = run_replicat(
            cfg,
            "demo_cdc",
            target_driver=_make_target() if target_mode == "offline_harness" else None,
        )
        cdc_ok = int(ext_inc["captured"]) == 6 and int(rep_inc["applied"]) == 6  # type: ignore[call-overload]
        steps.append({
            "step": "live_cdc_cycle",
            "ok": cdc_ok,
            "ms": round((time.monotonic() - s3) * 1000, 1),
            "detail": "captured={} applied={} (4I/1U/1D)".format(
                ext_inc["captured"], rep_inc["applied"]
            ),
        })

        s4 = time.monotonic()
        diff_rep = run_diff(
            cfg,
            sample_rows=0,
            target_driver=_make_target() if target_mode == "offline_harness" else None,
        )
        final_rows = {td.target_table: td.target_count for td in diff_rep.tables}
        final_total = sum(final_rows.values())
        steps.append({
            "step": "final_diff",
            "ok": diff_rep.passed,
            "ms": round((time.monotonic() - s4) * 1000, 1),
            "detail": "drift=0 total_rows={}".format(final_total)
            if diff_rep.passed
            else "drift detected",
        })

        elapsed = round(time.monotonic() - t0, 3)
        ok = bool(
            stats.failed_chunks == 0
            and test_res.passed
            and count_res.passed
            and data_passed
            and cdc_ok
            and diff_rep.passed
        )
        return {
            "ok": ok,
            "target_mode": target_mode,
            "elapsed_sec": elapsed,
            "tables": stats.tables,
            "initial_rows": stats.total_rows,
            "total_rows": final_total,
            "rows": final_rows,
            "readiness_pct": rep.readiness_pct,
            "cdc": {
                "extract": "demo_cdc",
                "mode": ext_inc.get("mode", "sqlite_diff"),
                "mutations": mutations,
                "captured": ext_inc["captured"],
                "applied": rep_inc["applied"],
                "cursor": rep_inc["cursor"],
            },
            "steps": steps,
            "validation": {
                "test": test_res.passed,
                "test_count": count_res.passed,
                "test_data": data_passed,
                "diff": diff_rep.passed,
            },
            "artifacts": {
                "work_dir": wdir if (keep or not auto_dir) else "(cleaned)",
                "report_html": report_html_path if (keep or not auto_dir) else None,
                "schema_sql": schema_sql_path if (keep or not auto_dir) else None,
                "proxy_toml": proxy_toml_path if (keep or not auto_dir) else None,
                "migration_impact_json": impact_json_path if (keep or not auto_dir) else None,
            },
        }
    finally:
        if auto_dir and not keep:
            shutil.rmtree(wdir, ignore_errors=True)

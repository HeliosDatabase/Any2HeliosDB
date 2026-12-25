"""v2 SQL Server (MSSQL) CDC capture via native ``cdc.fn_cdc_get_all_changes_*``.

Reads committed ``INSERT``, ``UPDATE`` (paired before/after via ``'all update old'``),
and ``DELETE`` rows directly from SQL Server's native Change Data Capture tables
over ``pyodbc`` — no Debezium, no JVM, no Kafka.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Set, Tuple

from ...core.catalog_model import Table
from ...core.change_record import DELETE, INSERT, UPDATE, ChangeRecord
from ...errors import Any2HeliosError
from ...sources.mssql.adapter import quote_mssql


def lsn_bytes_to_int(raw: bytes) -> int:
    """Convert a SQL Server ``binary(10)`` LSN value to a monotonic integer."""
    return int.from_bytes(bytes(raw), "big")


def lsn_bytes_to_hex(raw: bytes) -> str:
    """Format a SQL Server ``binary(10)`` LSN as uppercase ``0x...`` hex."""
    return "0x" + bytes(raw).hex().upper()


def lsn_hex_to_bytes(val: str) -> bytes:
    """Parse an uppercase/lowercase ``0x...`` LSN hex string into bytes."""
    cleaned = (val or "").strip().removeprefix("0x").removeprefix("0X")
    if not cleaned:
        raise ValueError("empty MSSQL LSN hex string")
    if len(cleaned) % 2 == 1:
        cleaned = "0" + cleaned
    return bytes.fromhex(cleaned)


def _as_bytes(raw: Any) -> bytes:
    if isinstance(raw, (bytes, bytearray, memoryview)):
        return bytes(raw)
    if isinstance(raw, str):
        return lsn_hex_to_bytes(raw)
    raise TypeError("unexpected LSN value type: {!r}".format(type(raw)))


class MssqlCdcSource:
    """Log-based SQL Server CDC capture using ``sys.fn_cdc_*`` and ``cdc.change_tables``."""

    def __init__(
        self,
        adapter: Any,
        schema: str,
        tables: List[Table],
        *,
        known_instances: Optional[Set[str]] = None,
    ) -> None:
        self.adapter = adapter
        self.schema = schema
        self.tables = tables
        # Previously known capture instances (from prior cycles); retention gap
        # errors fire only for already-known instances (A2H-03 Reviewer's correction).
        self.known_instances: Optional[Set[str]] = (
            {x.lower() for x in known_instances} if known_instances is not None else None
        )
        self.seen_instances: Set[str] = set()

    def _query_rows(self, sql: str, params: Tuple[Any, ...] = ()) -> Tuple[List[str], List[Tuple[Any, ...]]]:
        with self.adapter.conn.cursor() as cur:
            cur.execute(sql, params) if params else cur.execute(sql)
            cols = [str(d[0]) for d in (cur.description or [])]
            return cols, list(cur.fetchall())

    def verify_enabled(self) -> None:
        _cols, rows = self._query_rows(
            "SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()"
        )
        enabled = bool(rows and rows[0] and rows[0][0])
        if not enabled:
            raise Any2HeliosError(
                "SQL Server CDC is not enabled on the current database. "
                "Run `EXEC sys.sp_cdc_enable_db;` (and `EXEC sys.sp_cdc_enable_table ...;`) "
                "before running `a2h extract`."
            )

    def capture_instances(self) -> Dict[str, str]:
        _cols, rows = self._query_rows(
            "SELECT t.name, ct.capture_instance "
            "FROM cdc.change_tables ct "
            "JOIN sys.tables t ON t.object_id = ct.source_object_id "
            "JOIN sys.schemas s ON s.schema_id = t.schema_id "
            "WHERE s.name = ? "
            "ORDER BY ct.create_date DESC, ct.capture_instance DESC",
            (self.schema,),
        )
        # Rows are ordered newest-first; keep the newest capture instance per table.
        out: Dict[str, str] = {}
        for r in rows:
            if r and r[0] and r[1]:
                key = str(r[0]).lower()
                if key not in out:
                    out[key] = str(r[1])
        return out

    def max_lsn(self) -> Optional[bytes]:
        _cols, rows = self._query_rows("SELECT sys.fn_cdc_get_max_lsn()")
        if not rows or not rows[0] or rows[0][0] is None:
            return None
        return _as_bytes(rows[0][0])

    def _min_lsn(self, capture_instance: str) -> Optional[bytes]:
        _cols, rows = self._query_rows(
            "SELECT sys.fn_cdc_get_min_lsn(?)", (capture_instance,)
        )
        if not rows or not rows[0] or rows[0][0] is None:
            return None
        return _as_bytes(rows[0][0])

    def _increment_lsn(self, lsn: bytes) -> bytes:
        _cols, rows = self._query_rows(
            "SELECT sys.fn_cdc_increment_lsn(?)", (lsn,)
        )
        if not rows or not rows[0] or rows[0][0] is None:
            raise Any2HeliosError("SQL Server sys.fn_cdc_increment_lsn returned NULL")
        return _as_bytes(rows[0][0])

    def capture(
        self,
        since_lsn_hex: str,
        limit: int = 50_000,
    ) -> Tuple[List[ChangeRecord], str, List[str]]:
        self.verify_enabled()
        skipped: List[str] = []
        eligible: List[Table] = []
        for t in self.tables:
            if not (t.primary_key and t.primary_key.columns):
                skipped.append(t.name)
            else:
                eligible.append(t)

        to_lsn = self.max_lsn()
        if to_lsn is None:
            return [], since_lsn_hex or "", skipped
        to_hex = lsn_bytes_to_hex(to_lsn)
        if not since_lsn_hex:
            return [], to_hex, skipped

        since_lsn = lsn_hex_to_bytes(since_lsn_hex)
        if since_lsn > to_lsn:
            raise Any2HeliosError(
                "SQL Server CDC extract cursor {} orders ahead of max_lsn {} — "
                "database may have been restored or switched. Archive the trail "
                "and re-anchor before continuing.".format(lsn_bytes_to_hex(since_lsn), to_hex)
            )
        if since_lsn == to_lsn:
            return [], to_hex, skipped

        instances = self.capture_instances()
        from_lsn = self._increment_lsn(since_lsn)
        if from_lsn > to_lsn:
            return [], to_hex, skipped

        # Collect raw rows across tables so we can merge by (__$start_lsn, __$seqval, __$operation)
        raw_events: List[Tuple[bytes, bytes, int, Table, Dict[str, Any]]] = []
        self.seen_instances = set(self.known_instances or set())
        for t in eligible:
            ci = instances.get(t.name.lower())
            if not ci:
                skipped.append("{} (no capture instance)".format(t.name))
                continue
            ci_low = ci.lower()
            was_known = self.known_instances is None or ci_low in self.known_instances
            self.seen_instances.add(ci_low)
            min_lsn = self._min_lsn(ci)
            if was_known and min_lsn is not None and from_lsn < min_lsn:
                raise Any2HeliosError(
                    "SQL Server CDC retention expired for table {} (capture instance {}): "
                    "saved LSN {} is older than sys.fn_cdc_get_min_lsn {} — changes were "
                    "cleaned up before capture. Reload the table and re-anchor the extract.".format(
                        t.name, ci, lsn_bytes_to_hex(since_lsn), lsn_bytes_to_hex(min_lsn)
                    )
                )
            eff_from = max(from_lsn, min_lsn) if min_lsn is not None else from_lsn
            if eff_from > to_lsn:
                continue
            fn_name = "cdc.{}".format(quote_mssql("fn_cdc_get_all_changes_" + ci))
            cols, rows = self._query_rows(
                "SELECT * FROM {}(?, ?, N'all update old') "
                "ORDER BY __$start_lsn, __$seqval, __$operation".format(fn_name),
                (eff_from, to_lsn),
            )
            col_map = {c.name.lower(): c.name for c in t.columns}
            col_lower = [c.lower() for c in cols]
            lsn_idx = col_lower.index("__$start_lsn")
            seq_idx = col_lower.index("__$seqval")
            op_idx = col_lower.index("__$operation")
            for row in rows:
                start_lsn = _as_bytes(row[lsn_idx])
                seqval = _as_bytes(row[seq_idx])
                op_int = int(row[op_idx])
                payload: Dict[str, Any] = {}
                for i, cname in enumerate(cols):
                    if cname.startswith("__$"):
                        continue
                    payload[col_map.get(cname.lower(), cname)] = row[i]
                raw_events.append((start_lsn, seqval, op_int, t, payload))

        raw_events.sort(key=lambda item: (item[0], item[1], item[2], item[3].name))

        # Pair op=3 (update before) + op=4 (update after) on (table, start_lsn, seqval)
        emitted: List[Tuple[bytes, ChangeRecord]] = []
        pending_before: Dict[Tuple[str, bytes, bytes], Dict[str, Any]] = {}
        for start_lsn, seqval, op_int, t, payload in raw_events:
            pk_cols = list(t.primary_key.columns) if t.primary_key else []
            pair_key = (t.name, start_lsn, seqval)
            txn_int = lsn_bytes_to_int(start_lsn)
            if op_int == 3:
                pending_before[pair_key] = payload
                continue
            if op_int == 1:
                key = {pk: payload[pk] for pk in pk_cols if pk in payload}
                if key:
                    emitted.append((start_lsn, ChangeRecord(
                        op=DELETE, schema=self.schema, table=t.name,
                        key=key, after={}, txn_id=txn_int,
                    )))
            elif op_int == 2:
                key = {pk: payload[pk] for pk in pk_cols if pk in payload}
                if key:
                    emitted.append((start_lsn, ChangeRecord(
                        op=INSERT, schema=self.schema, table=t.name,
                        key=key, after=payload, txn_id=txn_int,
                    )))
            elif op_int == 4:
                before = pending_before.pop(pair_key, None)
                new_key = {pk: payload[pk] for pk in pk_cols if pk in payload}
                before_key: Optional[Dict[str, Any]] = None
                if before is not None:
                    old_key = {pk: before[pk] for pk in pk_cols if pk in before}
                    if pk_cols and len(old_key) == len(pk_cols) and len(new_key) == len(pk_cols) and old_key != new_key:
                        before_key = old_key
                if new_key:
                    emitted.append((start_lsn, ChangeRecord(
                        op=UPDATE, schema=self.schema, table=t.name,
                        key=new_key, after=payload, before_key=before_key or {}, txn_id=txn_int,
                    )))

        # Apply limit (never cutting mid-LSN / mid-transaction: if the first
        # transaction exceeds limit, take it whole — A2H-03).
        capped = False
        if limit > 0 and len(emitted) > limit:
            cut = limit
            if emitted[cut - 1][1].txn_id == emitted[cut][1].txn_id:
                target_tid = emitted[cut][1].txn_id
                back = cut - 1
                while back > 0 and emitted[back - 1][1].txn_id == target_tid:
                    back -= 1
                if back > 0:
                    cut = back
                else:
                    # First transaction alone exceeds limit: extend to its end.
                    fwd = cut
                    while fwd < len(emitted) and emitted[fwd][1].txn_id == target_tid:
                        fwd += 1
                    cut = fwd
            if cut < len(emitted):
                capped = True
                emitted = emitted[:cut]

        records: List[ChangeRecord] = []
        seq_by_lsn: Dict[int, int] = {}
        last_lsn_hex = to_hex
        for idx, (start_lsn, rec) in enumerate(emitted):
            lsn_int = lsn_bytes_to_int(start_lsn)
            seq = seq_by_lsn.get(lsn_int, 0)
            seq_by_lsn[lsn_int] = seq + 1
            rec.source_pos = [lsn_int, seq]
            nxt = emitted[idx + 1][1] if idx + 1 < len(emitted) else None
            if nxt is None or nxt.txn_id != rec.txn_id:
                rec.txn_end = True
            records.append(rec)
            last_lsn_hex = lsn_bytes_to_hex(start_lsn)

        advance_hex = last_lsn_hex if (capped and records) else to_hex
        return records, advance_hex, skipped

    def lag(self, trailed_lsn_hex: Optional[str]) -> Dict[str, object]:
        cur = self.max_lsn()
        cur_hex = lsn_bytes_to_hex(cur) if cur is not None else None
        behind: Optional[int] = None
        if cur is not None and trailed_lsn_hex:
            try:
                behind = lsn_bytes_to_int(cur) - lsn_bytes_to_int(lsn_hex_to_bytes(trailed_lsn_hex))
            except ValueError:
                behind = None
        return {
            "mode": "mssql_cdc",
            "trailed_lsn": trailed_lsn_hex or None,
            "current_lsn": cur_hex,
            "lsn_behind": behind,
        }

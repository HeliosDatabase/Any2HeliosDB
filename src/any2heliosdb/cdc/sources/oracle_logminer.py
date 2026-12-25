"""v2 Oracle CDC capture: LogMiner (``V$LOGMNR_CONTENTS``).

True log-based change capture for Oracle sources with minimal supplemental
logging enabled (``ALTER DATABASE ADD SUPPLEMENTAL LOG DATA``). Reads
committed ``INSERT``, ``UPDATE``, and ``DELETE`` redo SQL directly from
``DBMS_LOGMNR`` / ``V$LOGMNR_CONTENTS`` over plain ``oracledb`` SQL — no JVM,
no Kafka, no GoldenGate license.
"""
from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Tuple

from ...core.catalog_model import Table
from ...core.change_record import DELETE, INSERT, UPDATE, ChangeRecord
from ...errors import Any2HeliosError

_TO_DATE_RE = re.compile(
    r"^(?:TO_DATE|TO_TIMESTAMP|TO_TIMESTAMP_TZ)\s*\(\s*'((?:[^']|'')*)'",
    re.IGNORECASE,
)
_HEXTORAW_RE = re.compile(r"^HEXTORAW\s*\(\s*'([0-9A-Fa-f]*)'\s*\)$", re.IGNORECASE)
_EMPTY_CLOB_RE = re.compile(r"^EMPTY_CLOB\s*\(\s*\)$", re.IGNORECASE)
_EMPTY_BLOB_RE = re.compile(r"^EMPTY_BLOB\s*\(\s*\)$", re.IGNORECASE)
_INT_RE = re.compile(r"^[+-]?\d+$")
_FLOAT_RE = re.compile(r"^[+-]?\d+\.\d+$")


def _strip_ident(raw: str) -> str:
    s = (raw or "").strip()
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        return s[1:-1].replace('""', '"')
    return s


def _split_top_level_commas(text: str) -> List[str]:
    parts: List[str] = []
    buf: List[str] = []
    depth = 0
    in_sq = False
    in_dq = False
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
        elif in_dq:
            buf.append(ch)
            if ch == '"':
                if i + 1 < n and text[i + 1] == '"':
                    buf.append('"')
                    i += 2
                    continue
                in_dq = False
        else:
            if ch == "'":
                in_sq = True
                buf.append(ch)
            elif ch == '"':
                in_dq = True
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


def _find_matching_paren(text: str, open_idx: int) -> int:
    depth = 1
    in_sq = False
    in_dq = False
    i = open_idx + 1
    n = len(text)
    while i < n:
        ch = text[i]
        if in_sq:
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    i += 2
                    continue
                in_sq = False
        elif in_dq:
            if ch == '"':
                if i + 1 < n and text[i + 1] == '"':
                    i += 2
                    continue
                in_dq = False
        else:
            if ch == "'":
                in_sq = True
            elif ch == '"':
                in_dq = True
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return i
        i += 1
    return -1


def _find_top_level_keyword(text: str, keyword: str, start: int = 0) -> int:
    kw = keyword.upper()
    klen = len(kw)
    depth = 0
    in_sq = False
    in_dq = False
    i = start
    n = len(text)
    while i < n:
        ch = text[i]
        if in_sq:
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    i += 2
                    continue
                in_sq = False
        elif in_dq:
            if ch == '"':
                if i + 1 < n and text[i + 1] == '"':
                    i += 2
                    continue
                in_dq = False
        else:
            if ch == "'":
                in_sq = True
            elif ch == '"':
                in_dq = True
            elif ch == "(":
                depth += 1
            elif ch == ")" and depth > 0:
                depth -= 1
            elif depth == 0 and text[i:i + klen].upper() == kw:
                before_ok = i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")
                after_pos = i + klen
                after_ok = after_pos >= n or not (text[after_pos].isalnum() or text[after_pos] == "_")
                if before_ok and after_ok:
                    return i
        i += 1
    return -1


def _split_top_level_and(where_sql: str) -> List[str]:
    parts: List[str] = []
    start = 0
    while True:
        idx = _find_top_level_keyword(where_sql, "AND", start)
        if idx < 0:
            break
        piece = where_sql[start:idx].strip()
        if piece:
            parts.append(piece)
        start = idx + 3
    tail = where_sql[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _parse_value(raw: str) -> Any:
    s = (raw or "").strip()
    if not s or s.upper() == "NULL":
        return None
    if _EMPTY_CLOB_RE.match(s):
        return ""
    if _EMPTY_BLOB_RE.match(s):
        return b""
    m_raw = _HEXTORAW_RE.match(s)
    if m_raw:
        hex_str = m_raw.group(1)
        return bytes.fromhex(hex_str) if len(hex_str) % 2 == 0 else bytes.fromhex("0" + hex_str)
    m_dt = _TO_DATE_RE.match(s)
    if m_dt:
        return m_dt.group(1).replace("''", "'")
    if len(s) >= 2 and s[0] == "'" and s[-1] == "'":
        return s[1:-1].replace("''", "'")
    if len(s) >= 3 and s[0] in ("N", "n") and s[1] == "'" and s[-1] == "'":
        return s[2:-1].replace("''", "'")
    if _INT_RE.match(s):
        return int(s)
    if _FLOAT_RE.match(s):
        return float(s)
    return s


def _parse_assignments(clauses: List[str], col_map: Dict[str, str], skip_rowid: bool) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for item in clauses:
        s = item.strip()
        if not s:
            continue
        m_null = re.match(r'^("?(?:[^"]|"")+"?|[A-Za-z_][A-Za-z0-9_$#]*)\s+IS\s+NULL$', s, re.IGNORECASE)
        if m_null:
            cname = _strip_ident(m_null.group(1))
            if skip_rowid and cname.upper() == "ROWID":
                continue
            out[col_map.get(cname.lower(), cname)] = None
            continue
        eq_idx = -1
        in_sq = False
        in_dq = False
        i = 0
        while i < len(s):
            ch = s[i]
            if in_sq:
                if ch == "'":
                    if i + 1 < len(s) and s[i + 1] == "'":
                        i += 2
                        continue
                    in_sq = False
            elif in_dq:
                if ch == '"':
                    if i + 1 < len(s) and s[i + 1] == '"':
                        i += 2
                        continue
                    in_dq = False
            else:
                if ch == "'":
                    in_sq = True
                elif ch == '"':
                    in_dq = True
                elif ch == "=":
                    eq_idx = i
                    break
            i += 1
        if eq_idx < 0:
            continue
        cname = _strip_ident(s[:eq_idx])
        if skip_rowid and cname.upper() == "ROWID":
            continue
        val_raw = s[eq_idx + 1:].strip()
        out[col_map.get(cname.lower(), cname)] = _parse_value(val_raw)
    return out


def parse_logminer_redo(
    sql_redo: str,
    op_code: int,
    table: Table,
) -> Optional[Tuple[str, Dict[str, Any], Optional[Dict[str, Any]], Optional[Dict[str, Any]]]]:
    """Parse one ``V$LOGMNR_CONTENTS.SQL_REDO`` statement into ``(op, key, after, before_key)``."""
    sql = (sql_redo or "").strip().rstrip(";").strip()
    if not sql:
        return None
    col_map = {c.name.lower(): c.name for c in table.columns}
    pk_cols = list(table.primary_key.columns) if table.primary_key and table.primary_key.columns else []

    if op_code == 1:
        open_cols = sql.find("(")
        if open_cols < 0:
            return None
        close_cols = _find_matching_paren(sql, open_cols)
        if close_cols < 0:
            return None
        val_kw = _find_top_level_keyword(sql, "VALUES", close_cols + 1)
        if val_kw < 0:
            return None
        open_vals = sql.find("(", val_kw)
        if open_vals < 0:
            return None
        close_vals = _find_matching_paren(sql, open_vals)
        if close_vals < 0:
            return None
        cols = [_strip_ident(c) for c in _split_top_level_commas(sql[open_cols + 1:close_cols])]
        vals = [_parse_value(v) for v in _split_top_level_commas(sql[open_vals + 1:close_vals])]
        if len(cols) != len(vals):
            return None
        after = {col_map.get(c.lower(), c): v for c, v in zip(cols, vals)}
        key = {pk: after[pk] for pk in pk_cols if pk in after}
        return INSERT, key, after, None

    if op_code == 2:
        where_kw = _find_top_level_keyword(sql, "WHERE")
        if where_kw < 0:
            return None
        where_map = _parse_assignments(
            _split_top_level_and(sql[where_kw + 5:].strip()), col_map, skip_rowid=True
        )
        key = {pk: where_map[pk] for pk in pk_cols if pk in where_map}
        return DELETE, key, {}, None

    if op_code == 3:
        set_kw = _find_top_level_keyword(sql, "SET")
        if set_kw < 0:
            return None
        where_kw = _find_top_level_keyword(sql, "WHERE", set_kw + 3)
        if where_kw < 0:
            return None
        set_map = _parse_assignments(
            _split_top_level_commas(sql[set_kw + 3:where_kw].strip()), col_map, skip_rowid=True
        )
        where_map = _parse_assignments(
            _split_top_level_and(sql[where_kw + 5:].strip()), col_map, skip_rowid=True
        )
        after = dict(where_map)
        after.update(set_map)
        old_pk = {pk: where_map[pk] for pk in pk_cols if pk in where_map}
        new_pk = {pk: (set_map[pk] if pk in set_map else where_map[pk]) for pk in pk_cols if pk in set_map or pk in where_map}
        before_key: Optional[Dict[str, Any]] = None
        if pk_cols and len(old_pk) == len(pk_cols) and len(new_pk) == len(pk_cols) and old_pk != new_pk:
            before_key = old_pk
        return UPDATE, new_pk, after, before_key

    return None


def _xid_to_int(xid_raw: Any, xidusn: Any = None, xidslt: Any = None, xidsqn: Any = None) -> Optional[int]:
    if isinstance(xid_raw, (bytes, bytearray, memoryview)):
        raw = bytes(xid_raw)
        return int.from_bytes(raw, "big") if raw else None
    if isinstance(xid_raw, str):
        cleaned = xid_raw.strip().removeprefix("0x").removeprefix("0X")
        if cleaned:
            try:
                return int(cleaned, 16)
            except ValueError:
                pass
    if xidusn is not None and xidslt is not None and xidsqn is not None:
        return ((int(xidusn) & 0xFFFF) << 48) | ((int(xidslt) & 0xFFFF) << 32) | (int(xidsqn) & 0xFFFFFFFF)
    return None


class OracleLogMinerSource:
    """Log-based Oracle CDC capture driven by ``DBMS_LOGMNR`` and ``V$LOGMNR_CONTENTS``."""

    def __init__(self, adapter: Any, schema: str, tables: List[Table]) -> None:
        self.adapter = adapter
        self.schema = schema
        self.tables = tables

    def _qall(self, sql: str, **binds: Any) -> List[Tuple[Any, ...]]:
        if hasattr(self.adapter, "_qall"):
            return list(self.adapter._qall(sql, **binds))
        with self.adapter.conn.cursor() as cur:
            cur.execute(sql, binds) if binds else cur.execute(sql)
            return list(cur.fetchall())

    def _exec(self, sql: str, binds: Optional[Dict[str, Any]] = None) -> None:
        with self.adapter.conn.cursor() as cur:
            if binds:
                cur.execute(sql, binds)
            else:
                cur.execute(sql)

    def epoch_identity(self) -> Optional[str]:
        """Return ``<dbid>:<resetlogs_change#>`` to detect Oracle RESETLOGS/PITR epoch changes."""
        try:
            rows = self._qall("SELECT dbid || ':' || resetlogs_change# FROM v$database")
            if rows and rows[0] and rows[0][0]:
                return str(rows[0][0]).strip()
        except Exception:  # noqa: BLE001
            return None
        return None

    def _verify_supplemental_logging(self) -> None:
        rows = self._qall(
            "SELECT supplemental_log_data_pk, supplemental_log_data_all FROM v$database"
        )
        pk_flag = (
            str(rows[0][0]).strip().upper()
            if rows and rows[0] and len(rows[0]) >= 1 and rows[0][0] is not None
            else "NO"
        )
        all_flag = (
            str(rows[0][1]).strip().upper()
            if rows and rows[0] and len(rows[0]) >= 2 and rows[0][1] is not None
            else "NO"
        )
        if pk_flag != "YES" and all_flag != "YES":
            raise Any2HeliosError(
                "Oracle LogMiner CDC requires primary-key supplemental logging "
                "(V$DATABASE.SUPPLEMENTAL_LOG_DATA_PK = 'YES' or SUPPLEMENTAL_LOG_DATA_ALL = 'YES'; "
                "got PK={}, ALL={}). Run "
                "`ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;` "
                "on the source database.".format(pk_flag, all_flag)
            )

    def _logfiles_for_range(self, start_scn: int, end_scn: int) -> List[str]:
        paths: List[str] = []
        seen = set()
        arch_rows = self._qall(
            "SELECT name FROM v$archived_log WHERE name IS NOT NULL "
            "AND next_change# >= :s AND first_change# <= :e ORDER BY first_change#",
            s=int(start_scn),
            e=int(end_scn),
        )
        online_rows = self._qall(
            "SELECT lf.member FROM v$log l JOIN v$logfile lf ON lf.group# = l.group# "
            "WHERE l.status IN ('CURRENT', 'ACTIVE') ORDER BY l.sequence#"
        )
        for row in list(arch_rows) + list(online_rows):
            if row and row[0]:
                p = str(row[0])
                if p not in seen:
                    seen.add(p)
                    paths.append(p)
        return paths

    def capture(
        self,
        since_scn: int,
        limit: int = 50_000,
    ) -> Tuple[List[ChangeRecord], int, List[str]]:
        self._verify_supplemental_logging()
        current_scn = int(self.adapter.current_scn())
        by_name: Dict[str, Table] = {}
        skipped: List[str] = []
        for t in self.tables:
            if not (t.primary_key and t.primary_key.columns):
                skipped.append(t.name)
                continue
            by_name[t.name.upper()] = t

        if since_scn <= 0:
            return [], current_scn, skipped
        if current_scn <= since_scn or not by_name:
            return [], max(since_scn, current_scn), skipped

        logfiles = self._logfiles_for_range(since_scn, current_scn)
        if not logfiles:
            return [], current_scn, skipped

        started = False
        records: List[ChangeRecord] = []
        capped = False
        last_scn = since_scn
        try:
            for idx, path in enumerate(logfiles):
                opt = "DBMS_LOGMNR.NEW" if idx == 0 else "DBMS_LOGMNR.ADDFILE"
                self._exec(
                    "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :p, OPTIONS => {}); END;".format(opt),
                    {"p": path},
                )
            self._exec(
                "BEGIN DBMS_LOGMNR.START_LOGMNR("
                "STARTSCN => :s, ENDSCN => :e, "
                "OPTIONS => DBMS_LOGMNR.COMMITTED_DATA_ONLY + DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG"
                "); END;",
                {"s": int(since_scn) + 1, "e": int(current_scn)},
            )
            started = True

            # Do NOT add ORDER BY scn, rs_id, ssn: Oracle returns rows grouped by
            # transaction in commit order, and re-sorting mixes transactions (A2H-82).
            rows = self._qall(
                "SELECT scn, operation_code, table_name, sql_redo, xid, xidusn, xidslt, xidsqn "
                "FROM v$logmnr_contents "
                "WHERE seg_owner = :o AND operation_code IN (1, 2, 3)",
                o=self.schema.upper(),
            )
            seq_by_scn: Dict[int, int] = {}
            parsed_rows: List[Tuple[int, Optional[int], ChangeRecord]] = []
            for row in rows:
                row_scn = int(row[0])
                op_code = int(row[1])
                tname = str(row[2] or "").upper()
                sql_redo = str(row[3] or "")
                xid_raw = row[4] if len(row) > 4 else None
                xidusn = row[5] if len(row) > 5 else None
                xidslt = row[6] if len(row) > 6 else None
                xidsqn = row[7] if len(row) > 7 else None

                tbl = by_name.get(tname)
                if tbl is None:
                    continue
                parsed = parse_logminer_redo(sql_redo, op_code, tbl)
                if parsed is None:
                    raise Any2HeliosError(
                        "Oracle LogMiner CDC: failed to parse SQL_REDO for {}.{} at SCN {}: {!r}".format(
                            self.schema, tbl.name, row_scn, sql_redo[:160]
                        )
                    )
                op, key, after, before_key = parsed
                pk_cols = list(tbl.primary_key.columns) if tbl.primary_key else []
                missing_pk = [pk for pk in pk_cols if pk not in key or key[pk] is None]
                if not key or missing_pk:
                    raise Any2HeliosError(
                        "Oracle LogMiner CDC: change on {}.{} at SCN {} is missing primary-key "
                        "column(s) {}. Enable primary-key supplemental logging with "
                        "`ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;`.".format(
                            self.schema, tbl.name, row_scn, missing_pk or pk_cols
                        )
                    )
                seq = seq_by_scn.get(row_scn, 0)
                seq_by_scn[row_scn] = seq + 1
                tid = _xid_to_int(xid_raw, xidusn, xidslt, xidsqn)
                parsed_rows.append(
                    (
                        row_scn,
                        tid,
                        ChangeRecord(
                            op=op,
                            schema=self.schema,
                            table=tbl.name,
                            key=key,
                            after=after or {},
                            before_key=before_key or {},
                            scn=row_scn,
                            source_pos=[row_scn, seq],
                            txn_id=tid,
                        ),
                    )
                )

            # Never cut a batch mid-SCN or mid-transaction (A2H-82).
            if limit > 0 and len(parsed_rows) > limit:
                cut = limit
                while cut < len(parsed_rows):
                    prev_scn, prev_tid, _ = parsed_rows[cut - 1]
                    cur_scn, cur_tid, _ = parsed_rows[cut]
                    same_scn = cur_scn == prev_scn
                    same_txn = (prev_tid is not None and cur_tid == prev_tid)
                    if not same_scn and not same_txn:
                        break
                    cut += 1
                if cut < len(parsed_rows):
                    capped = True
                    parsed_rows = parsed_rows[:cut]

            for row_scn, _tid, rec in parsed_rows:
                records.append(rec)
                last_scn = row_scn
        finally:
            if started:
                try:
                    self._exec("BEGIN DBMS_LOGMNR.END_LOGMNR; END;")
                except Exception:  # noqa: BLE001
                    pass

        for idx, rec in enumerate(records):
            if rec.txn_id is None:
                continue
            nxt = records[idx + 1] if idx + 1 < len(records) else None
            if nxt is None or nxt.txn_id != rec.txn_id:
                rec.txn_end = True

        advance_scn = last_scn if capped else current_scn
        # Rewind to just before the oldest open transaction so changes written
        # before current_scn and committed later are never skipped (A2H-82).
        try:
            open_rows = self._qall("SELECT MIN(start_scn) FROM v$transaction")
            if open_rows and open_rows[0] and open_rows[0][0] is not None:
                min_open_scn = int(open_rows[0][0])
                if min_open_scn > 0:
                    advance_scn = min(advance_scn, max(since_scn, min_open_scn - 1))
        except Exception:  # noqa: BLE001 - restricted role / fake without v$transaction
            pass
        return records, advance_scn, skipped

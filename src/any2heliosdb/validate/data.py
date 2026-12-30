"""TEST_DATA: content-level parity via per-row SHA256 comparison.

Mirrors Ora2Pg's ``-t TEST_DATA``: sample up to ``sample_rows`` rows from both
sides ordered by the primary key, hash each row's values identically on both
sides, and report rows that differ (stopping after ``max_errors`` so a badly
diverged table fails fast). A table with no primary key cannot be aligned
row-for-row, so it is validated by comparing the order-independent MULTISET of
per-row checksums (sorted) on both sides — a keyless table is still checked, not
skipped.

Row hashing is value-by-value with a field separator, normalizing ``None`` and
rendering everything through ``str`` so the source tuple and the target tuple
produce the same digest for equal data regardless of driver representation.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import heapq
import re
from decimal import Decimal, InvalidOperation
from typing import Iterable, List, Optional, Sequence, Tuple

from ..constants import Severity
from ..core.catalog_model import Table
from ..core.identifiers import quote_table as _quote_table, render_ident as _ident
from ..sources.base import SourceAdapter
from ..target.base import TargetDriver
from .model import ValidationResult, ValidationType

# Separators chosen to be vanishingly unlikely inside rendered field values, so
# distinct field boundaries cannot collide (e.g. ["a", "b"] vs ["a|b"]).
_NULL_SENTINEL = "\x00\\N\x00"
_FIELD_SEP = "\x01"
_ISO_TZ_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$"
)


def _pg_array_literal(seq: Sequence[object]) -> str:
    """Serialize a Python list/tuple to the PostgreSQL array literal text form.

    A PG ``text[]`` column (which a2h maps to TEXT on the target) is loaded by
    psycopg's COPY as the array literal ``{a,"b c",NULL}``; the source side hands
    the same column back as a native Python list. This reproduces psycopg/PG's
    ``array_out`` so the two render identically: an element is double-quoted iff
    it is empty, equals NULL, or contains a brace/comma/quote/backslash/whitespace
    (with ``"`` and ``\\`` backslash-escaped); NULL elements render bare as NULL.
    """
    parts = []
    for el in seq:
        if el is None:
            parts.append("NULL")
        elif isinstance(el, (list, tuple)):
            parts.append(_pg_array_literal(el))
        else:
            s = "1" if el is True else "0" if el is False else str(el)
            if (s == "" or s.upper() == "NULL"
                    or any(ch in s for ch in '{},"\\') or any(ch.isspace() for ch in s)):
                s = '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'
            parts.append(s)
    return "{" + ",".join(parts) + "}"


def _render(v: object) -> str:
    """Canonical rendering of one field value, robust to driver representation.

    Binary is normalized to a hex string so an Oracle ``bytes`` BLOB and a psycopg
    ``memoryview`` bytea with identical content hash equal (they don't under bare
    ``str()``). Everything else renders through ``str`` (numbers/dates/text agree
    across the two drivers under ``str``)."""
    if v is None:
        return _NULL_SENTINEL
    if isinstance(v, bool):
        # A boolean-ish source column (e.g. MySQL TINYINT(1) -> BOOLEAN) comes
        # back as 1/0 on one side and True/False on the other; canonicalize so
        # they hash equal. (bool must be checked before int, being a subclass.)
        return "1" if v else "0"
    if isinstance(v, (Decimal, float)):
        # Numeric representation varies by driver/target: a NUMBER(10,2) salary
        # comes back from Oracle as float 125000.5, from MySQL as Decimal with
        # the column scale's trailing zeros (125000.50), and from HeliosDB as
        # Decimal('125000.5'). Canonicalize to a trailing-zero-free decimal string
        # so semantically-equal numbers hash equal regardless of representation
        # (different *values* still differ — this never masks a real mismatch).
        try:
            d = Decimal(str(v)).normalize()
            # normalize() can yield scientific notation (e.g. 1E+2); expand it,
            # and collapse a negative-zero to "0".
            s = format(d, "f")
            return s if s != "-0" else "0"
        except (InvalidOperation, ValueError):
            return str(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        b = v.tobytes() if isinstance(v, memoryview) else bytes(v)
        # Some targets return BYTEA as the PostgreSQL hex *string* '\xDEADBEEF'
        # (a bytea type-OID quirk) — and may hand it back typed as bytes, so the
        # client gets the literal b'\\x...' rather than the decoded value.
        # Decode it to the same hex the source's raw bytes produce.
        if len(b) >= 2 and b[:2] == b"\\x":
            body = b[2:]
            if body and len(body) % 2 == 0 and all(chr(c) in "0123456789abcdefABCDEF" for c in body):
                return "\x00BIN\x00" + body.decode("ascii").lower()
        return "\x00BIN\x00" + b.hex()
    if isinstance(v, str) and len(v) >= 2 and v[0] == "\\" and v[1] == "x" and len(v) % 2 == 0:
        # Same quirk, but the target typed it as text so psycopg returns a str.
        hexbody = v[2:]
        if hexbody and all(c in "0123456789abcdefABCDEF" for c in hexbody):
            return "\x00BIN\x00" + hexbody.lower()
    if isinstance(v, _dt.datetime):
        # A timestamptz round-trips tz-aware from one side (source PostgreSQL hands
        # it back in the session tz) and naive from another (HeliosDB returns
        # timestamptz over the wire without the offset). The stored *instant* is
        # the same, so compare on that: convert an aware value to UTC and drop the
        # tzinfo; treat a naive value as already-UTC. Microseconds are preserved.
        if v.tzinfo is not None:
            v = v.astimezone(_dt.timezone.utc).replace(tzinfo=None)
        return "\x00TS\x00" + v.isoformat(sep=" ")
    if isinstance(v, str) and _ISO_TZ_TS_RE.match(v):
        # Embedded drivers may return TIMESTAMPTZ values as ISO-8601 strings
        # (e.g. '2026-10-01T12:01:00+00:00') while sources yield datetime objects.
        try:
            iso = v[:-1] + "+00:00" if v.endswith("Z") else v
            dt = _dt.datetime.fromisoformat(iso).astimezone(_dt.timezone.utc).replace(tzinfo=None)
            return "\x00TS\x00" + dt.isoformat(sep=" ")
        except ValueError:
            pass
    if isinstance(v, (list, tuple)):
        # An ARRAY source column (a2h maps it to TEXT on the target, where it is
        # stored as the PG array literal). Render the native list the same way so
        # the source list and the target text hash equal.
        return _pg_array_literal(v)
    return str(v)


def row_checksum(values: Iterable[object]) -> str:
    """SHA256 hex digest of a row's values (order-sensitive, NULL-aware).

    Each field is **length-framed**: we feed the field's UTF-8 byte length (as a
    fixed-width decimal prefix terminated by ``_FIELD_SEP``) followed by its bytes.
    A bare delimiter join is ambiguous — a rendered value containing the delimiter
    could shift a field boundary, so two different rows could collide (e.g.
    ``("a", "b\\x01c")`` and ``("a\\x01b", "c")`` join to the same byte stream).
    Framing by length makes the boundaries unambiguous, so distinct rows can never
    hash identically while equal rows still match (both sides run this same code)."""
    h = hashlib.sha256()
    for v in values:
        b = _render(v).encode("utf-8")
        # length prefix (decimal) + separator + payload => self-delimiting frame
        h.update(str(len(b)).encode("ascii"))
        h.update(_FIELD_SEP.encode("utf-8"))
        h.update(b)
    return h.hexdigest()


def _column_names(table: Table) -> List[str]:
    return [c.name for c in table.columns]


def _table(table: Table, preserve_case: bool) -> str:
    """Quote the table's (already case-folded) target name for direct SQL.

    ``target_name`` applies the case policy; this adds quoting only when needed
    (reserved word / mixed case), matching exactly what the loader and the DDL
    emitter produce so the validators query the same name that was created.
    """
    return _quote_table(table.target_name(preserve_case))


def _pk_component_key(v: object) -> Tuple:
    """Reduce one PK component to a collation-STABLE, NULL-safe sort key.

    Source and target ``ORDER BY`` collate a string PK differently (case/accent
    folding vs raw bytes), so trusting either DB's ordering lets equal rows line up
    out of order and the row-by-row compare false-fails. Reduce a string to its raw
    UTF-8 bytes — a byte order both sides agree on regardless of DB collation, and
    identical to Python's own ``str`` ordering (UTF-8 byte order preserves code-point
    order), so small-table behaviour is unchanged. ``None`` sorts deterministically
    before non-NULL values without raising ``TypeError``.
    """
    if v is None:
        return (0, b"")
    if isinstance(v, str):
        return (1, v.encode("utf-8"))
    if isinstance(v, (bytes, bytearray, memoryview)):
        return (1, bytes(v))
    return (1, v)


def _pk_sort_key(row: Sequence[object], pk_idx: Sequence[int]) -> Tuple:
    """The byte-canonical, collation-stable sort key of *row*'s PK columns."""
    return tuple(_pk_component_key(row[i]) for i in pk_idx)


def _source_rows(
    source: SourceAdapter, table: Table, columns: Sequence[str], pk_cols: Sequence[str],
    limit: int, batch_size: int,
) -> List[Tuple]:
    """The *limit* rows with the smallest byte-canonical PK, WITHOUT materializing
    the whole table.

    ``stream_rows`` is order-agnostic and streams server-side (fetched in
    ``batch_size`` chunks), so a bounded heap keeps only the ``limit`` smallest rows
    by the collation-stable PK key — resident memory is O(limit), not O(table). For
    a full compare (``limit`` huge) this degrades to sorting every row, matching the
    pre-fix behaviour for that case.
    """
    pk_idx = [columns.index(c) for c in pk_cols]
    stream = source.stream_rows(table, columns, arraysize=batch_size)
    return heapq.nsmallest(limit, stream, key=lambda r: _pk_sort_key(r, pk_idx))


def _target_rows(
    target: TargetDriver, table: Table, columns: Sequence[str], pk_cols: Sequence[str],
    limit: int, preserve_case: bool,
) -> List[Tuple]:
    cols = ", ".join(_ident(c, preserve_case) for c in columns)
    order = ", ".join(_ident(c, preserve_case) for c in pk_cols)
    sql = "SELECT {} FROM {} ORDER BY {} LIMIT {}".format(
        cols, _table(table, preserve_case), order, int(limit)
    )
    rows = target.query(sql)
    # The SQL ORDER BY samples the smallest ``limit`` rows in the TARGET's collation;
    # re-sort them by the same byte-canonical PK key the source used so the two
    # ordered sequences align for the merge regardless of the target's collation.
    pk_idx = [columns.index(c) for c in pk_cols]
    return sorted(rows, key=lambda r: _pk_sort_key(r, pk_idx))


def _target_rows_for_keys(
    target: TargetDriver,
    table: Table,
    columns: Sequence[str],
    pk_cols: Sequence[str],
    key_tuples: Sequence[Sequence[object]],
    preserve_case: bool,
    *,
    render_literal,
    quote_ident_fn=None,
    quote_table_fn=None,
    chunk_size: int = 200,
) -> List[Tuple]:
    """Fetch target rows matching the exact sampled source *key_tuples* (A2H-46).

    Avoids sorting the target table by a potentially different collation (and
    avoids ``COLLATE "C"`` index loss on ``en_US`` databases). Batches lookups
    into chunks of *chunk_size*.
    """
    if not key_tuples:
        return []
    qi = quote_ident_fn or (lambda c: _ident(c, preserve_case))
    qt = quote_table_fn(table.target_name(preserve_case)) if quote_table_fn else _table(table, preserve_case)
    cols_sql = ", ".join(qi(c) for c in columns)
    col_by_name = {c.name: c.data_type for c in table.columns}
    pk_types = [col_by_name.get(kc) for kc in pk_cols]
    pk_q = [qi(kc) for kc in pk_cols]
    rows: List[Tuple] = []
    step = max(1, int(chunk_size))
    for off in range(0, len(key_tuples), step):
        batch = key_tuples[off : off + step]
        if len(pk_cols) == 1:
            lits = ", ".join(render_literal(kt[0], pk_types[0]) for kt in batch)
            where = "{} IN ({})".format(pk_q[0], lits)
        else:
            clauses = []
            for kt in batch:
                cond = " AND ".join(
                    "{} = {}".format(qcol, render_literal(val, ctype))
                    for qcol, val, ctype in zip(pk_q, kt, pk_types)
                )
                clauses.append("({})".format(cond))
            where = " OR ".join(clauses)
        rows.extend(target.query("SELECT {} FROM {} WHERE {}".format(cols_sql, qt, where)))
    pk_idx = [columns.index(c) for c in pk_cols]
    return sorted(rows, key=lambda r: _pk_sort_key(r, pk_idx))


def _sql_literal(v: object) -> Optional[str]:
    """Render a sampled value as a portable SQL literal, or None to skip it.

    Conservative on purpose: only plain numbers and strings render (the common FK
    types). Anything else (bool, bytes, datetime, None, ...) returns None so the
    caller SKIPS that column rather than risk a wrong comparison — a validator must
    never false-fail.
    """
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float, Decimal)):
        return str(v)
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return None


def run_test_index(
    target: TargetDriver, table: Table, preserve_case: bool = False,
) -> ValidationResult:
    """TEST_INDEX: target-side index sanity for foreign-key columns.

    For each FK column it takes the per-value row counts from a ``GROUP BY`` (which
    the target answers by scanning/aggregating, **not** the point-lookup index) as
    ground truth, then runs an **index-eligible** equality lookup for the most
    common value and checks the two agree. A shortfall means the equality was
    answered from a stale/empty index — e.g. an FK index auto-created by ``ADD
    FOREIGN KEY`` but never backfilled from the rows loaded *before* the FK was
    added (a2h loads data first, adds FKs after). Standard row-by-row TEST_DATA
    can't catch this because it never filters or joins on an FK column.

    Portable + fail-safe: only ``GROUP BY`` and a plain equality on a rendered
    literal (no casts, no nested scalar subqueries that some targets reject, no
    bind params), and it NEVER reports a mismatch unless it has two valid,
    comparable counts — a column whose sample value can't be rendered or whose
    probe errors is skipped (DEGRADED), not failed. Target-only (no source needed).
    """
    result = ValidationResult(validation_type=ValidationType.TEST_INDEX)
    tname = _table(table, preserve_case)
    fk_cols: List[str] = []
    seen = set()
    for fk in (table.foreign_keys or []):
        for col in fk.columns:
            if col not in seen:
                seen.add(col)
                fk_cols.append(col)
    checks = 0
    for col in fk_cols:
        qc = _ident(col, preserve_case)
        try:
            truth = target.query(
                "SELECT {c}, count(*) FROM {t} WHERE {c} IS NOT NULL "
                "GROUP BY {c} ORDER BY count(*) DESC".format(c=qc, t=tname))
        except Exception as e:  # noqa: BLE001 -- a target that can't run the probe
            result.add_error(Severity.DEGRADED, table.fqn,
                             "FK-index check skipped for '{}': {}".format(col, str(e)[:140]))
            continue
        if not truth:
            continue                       # no non-null values to probe
        sample_val, true_count = truth[0][0], int(truth[0][1])
        lit = _sql_literal(sample_val)
        if lit is None:
            continue                       # unrenderable sample value -> skip (fail-safe)
        try:
            r = target.query("SELECT count(*) FROM {t} WHERE {c} = {v}".format(t=tname, c=qc, v=lit))
        except Exception as e:  # noqa: BLE001
            result.add_error(Severity.DEGRADED, table.fqn,
                             "FK-index check skipped for '{}': {}".format(col, str(e)[:140]))
            continue
        idx_count = int(r[0][0] or 0) if r and r[0] else 0
        checks += 1
        if idx_count != true_count:
            result.add_error(
                Severity.BLOCKER, table.fqn,
                "FK column '{}': an index-eligible lookup for the most common value "
                "returned {} row(s) but the true (GROUP BY) count is {} — the target "
                "likely served it from a stale index (FK index not backfilled?).".format(
                    col, idx_count, true_count))
    result.metrics["fk_columns_checked"] = checks
    result.metrics["mismatches"] = sum(
        1 for e in result.errors if e.severity is Severity.BLOCKER)
    return result


def run_test_data(
    source: SourceAdapter,
    target: TargetDriver,
    table: Table,
    sample_rows: int = 1000,
    max_errors: int = 10,
    preserve_case: bool = False,
    batch_size: int = 1000,
) -> ValidationResult:
    """Compare up to *sample_rows* rows of *table* by per-row SHA256.

    ``sample_rows <= 0`` compares every row. Both sides are pulled ordered by a
    **byte-canonical PK key** (collation-stable) and **merge-compared** on that key,
    so a source/target ``ORDER BY`` collation disagreement can no longer misalign
    equal string-PK rows into a false mismatch. The source is streamed in
    ``batch_size`` chunks into a bounded smallest-``sample_rows`` heap, so a large
    table is never fully resident (the audit's RAM blow-up). ``max_errors`` stops a
    badly-diverged table fast.

    Sampling caveat: when the source and target collate a string PK differently, the
    two "smallest N" samples can be different *sets* of rows; use ``sample_rows = 0``
    (full compare, always exact) to validate such tables precisely.
    """
    result = ValidationResult(validation_type=ValidationType.TEST_DATA)
    columns = _column_names(table)

    pk = table.primary_key
    if pk is None or not pk.columns:
        # No PK: rows can't be aligned 1:1, so compare the order-independent
        # MULTISET of per-row checksums (sorted) instead of declaring success.
        # This actually validates a keyless audit/log table rather than skipping
        # it (a skipped table could be fully corrupt and still "pass").
        src_hashes = sorted(row_checksum(r) for r in source.stream_rows(table, columns))
        tcols = ", ".join(_ident(c, preserve_case) for c in columns)
        tgt_rows = target.query("SELECT {} FROM {}".format(tcols, _table(table, preserve_case)))
        tgt_hashes = sorted(row_checksum(r) for r in tgt_rows)
        result.metrics["rows_compared"] = len(src_hashes)
        result.metrics["no_pk_multiset"] = True
        if len(src_hashes) != len(tgt_hashes):
            result.add_error(Severity.BLOCKER, table.fqn,
                             "row count differs (source={}, target={})".format(
                                 len(src_hashes), len(tgt_hashes)))
            result.metrics["mismatches"] = abs(len(src_hashes) - len(tgt_hashes))
            return result
        mism = sum(1 for a, b in zip(src_hashes, tgt_hashes) if a != b)
        if mism:
            result.add_error(Severity.BLOCKER, table.fqn,
                             "{} row(s) differ (no-PK multiset compare)".format(mism))
        result.metrics["mismatches"] = mism
        return result

    limit = sample_rows if sample_rows > 0 else 1_000_000_000
    bs = batch_size if batch_size and batch_size > 0 else 1000
    src_rows = _source_rows(source, table, columns, pk.columns, limit, bs)
    tgt_rows = _target_rows(target, table, columns, pk.columns, limit, preserve_case)

    if len(src_rows) != len(tgt_rows):
        result.add_error(
            Severity.BLOCKER,
            table.fqn,
            "sampled row count differs (source={}, target={})".format(
                len(src_rows), len(tgt_rows)
            ),
        )

    # Merge-compare the two byte-canonically ordered sequences on the PK: equal keys
    # get a checksum compare; a key present on only one side is itself a mismatch.
    # This aligns rows by identity rather than by position, so a differing collation
    # (or a single interior missing row) never cascades into false per-row mismatches.
    pk_idx = [columns.index(c) for c in pk.columns]
    i = j = 0
    compared = 0
    mismatches = 0
    while i < len(src_rows) and j < len(tgt_rows):
        sk = _pk_sort_key(src_rows[i], pk_idx)
        tk = _pk_sort_key(tgt_rows[j], pk_idx)
        if sk == tk:
            if row_checksum(src_rows[i]) != row_checksum(tgt_rows[j]):
                mismatches += 1
                result.add_error(Severity.BLOCKER, table.fqn,
                                 "row {} checksum mismatch".format(compared))
            compared += 1
            i += 1
            j += 1
        elif sk < tk:
            mismatches += 1
            result.add_error(Severity.BLOCKER, table.fqn,
                             "row {} present in source but missing from target".format(compared))
            i += 1
        else:
            mismatches += 1
            result.add_error(Severity.BLOCKER, table.fqn,
                             "row {} present in target but missing from source".format(compared))
            j += 1
        if mismatches >= max_errors:
            result.metrics["stopped_early"] = True
            break

    result.metrics["rows_compared"] = compared
    result.metrics["mismatches"] = mismatches
    return result

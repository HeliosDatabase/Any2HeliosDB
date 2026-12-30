"""CDC engine: wires registry + source capture + trail + replicat apply.

Symmetric Extract -> trail -> Replicat so capture and apply advance on their own
durable cursors. v1 source is Oracle SCN-watermark; the trail and replicat are
source-agnostic, so log-based sources (v2) and HeliosDB-as-source drop in here.
"""
from __future__ import annotations

import json
import os
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple

from ..core.change_record import INSERT, ChangeRecord, source_pos_key
from ..errors import Any2HeliosError
from ..target.base import parse_nano_version
from .deadletter import DeadLetter
from .posfile import read_pos, write_pos_atomic
from .registry import CdcRegistry, Extract, _reject_comma_table_names
from .replicat import Replicat
from .sources.oracle_scn import OracleScnSource
from .trail import Trail

# HeliosDB-Nano resolved INSERT ... ON CONFLICT DO UPDATE's quoted SET target in
# v3.58.2 (#34); v3.58.3 accepts E'...' escaped string literals so the replicat's
# bytea ON CONFLICT upsert (psycopg escapes bytea params as E'\\x..') works; and
# v3.58.5 backfills the index auto-created by ADD FOREIGN KEY from existing rows
# (without it, an index-driven lookup/join on an FK column after a load-then-add-
# FK migration silently returned too few rows). Require 3.58.5 so a keyed CDC
# apply — and the snapshot it builds on — are correct.
_NANO_MIN_CDC_VERSION = (3, 58, 5)


def _version_tuple(version: str):
    """Nano's X.Y.Z version tuple from a banner or version string, else None."""
    return parse_nano_version(version or "")


def _registry_path(cfg) -> str:
    return os.path.join(cfg.options.output_dir, "cdc.db")


def _trail_dir(cfg, name: str) -> str:
    return os.path.join(cfg.options.output_dir, "trail", name)


def _binlog_pos_file(cfg, name: str) -> str:
    return os.path.join(_trail_dir(cfg, name), "binlog.pos")


def _sqlite_state_file(cfg, name: str) -> str:
    return os.path.join(_trail_dir(cfg, name), "sqlite_state.json")


def _mssql_lsn_pos_file(cfg, name: str) -> str:
    return os.path.join(_trail_dir(cfg, name), "mssql_lsn.pos")


def _oracle_logminer_epoch_file(cfg, name: str) -> str:
    return os.path.join(_trail_dir(cfg, name), "epoch.id")


def _pg_partition_map_file(cfg, name: str) -> str:
    return os.path.join(_trail_dir(cfg, name), "partition_map.json")


def _mssql_instances_file(cfg, name: str) -> str:
    return os.path.join(_trail_dir(cfg, name), "mssql_instances.json")


def _load_json_file(path: str) -> Optional[object]:
    if not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _write_json_atomic(path: str, payload: object) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    write_pos_atomic(path, json.dumps(payload, sort_keys=True))


def _sqlite_trail_tail_base(trail: Trail) -> int:
    pos = trail.last_source_pos()
    if isinstance(pos, int) and not isinstance(pos, bool):
        return pos
    if (
        isinstance(pos, (list, tuple))
        and pos
        and isinstance(pos[0], int)
        and not isinstance(pos[0], bool)
    ):
        return pos[0]
    return 0


def _mssql_coord_key(lsn_hex: str) -> Optional[Tuple[int, int]]:
    from .sources.mssql_cdc import lsn_bytes_to_int, lsn_hex_to_bytes

    try:
        return source_pos_key(lsn_bytes_to_int(lsn_hex_to_bytes(lsn_hex)))
    except Exception:  # noqa: BLE001
        return None


def _mssql_coord_base(lsn_hex: str) -> Optional[int]:
    key = _mssql_coord_key(lsn_hex)
    return key[0] if key else None


def _mysql_coord_key(coord: str) -> Optional[Tuple[int, int]]:
    """Total-order key of a ``<file>:<pos>`` binlog coordinate string (pos file /
    ``current_position()`` format), comparable with record ``source_pos`` keys."""
    from .sources.mysql_binlog import binlog_pos_to_int

    log_file, _, log_pos = (coord or "").rpartition(":")
    if not log_file or not log_pos.isdigit():
        return None
    return source_pos_key(binlog_pos_to_int(log_file, int(log_pos)))


def _pg_coord_key(lsn: str) -> Optional[Tuple[int, int]]:
    """Total-order key of a PostgreSQL LSN string, comparable with record keys."""
    from .sources.postgres_logical import lsn_to_int

    return source_pos_key(lsn_to_int(lsn))


def _pg_epoch_file(cfg, name: str) -> str:
    return os.path.join(_trail_dir(cfg, name), "epoch.id")


def _require_matching_epoch_identity(path: str, identity: Optional[str],
                                     name: str) -> None:
    """Fail closed when the trail was written against a DIFFERENT LSN epoch.

    The LSN-order sanity check (:func:`_require_same_epoch`) cannot catch a
    coordinate rewind whose new LSNs happen to straddle the stale tail (a PITR
    restore, or pointing the extract at another cluster with the same trail
    directory): dedup would then silently drop genuinely new changes ordering
    at-or-below the tail. The cluster's ``system_identifier:timeline_id`` is the
    identity of the coordinate space itself, so persist it beside the trail and
    refuse to mix epochs. ``identity=None`` (probe unavailable) skips the check —
    the LSN-order guard still applies.
    """
    if identity is None:
        return
    prev = None
    if os.path.exists(path):
        with open(path, "r") as f:
            prev = f.read().strip() or None
    if prev is None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        write_pos_atomic(path, identity)
        return
    if prev != identity:
        raise Any2HeliosError(
            "CDC extract {0!r}: the trail was written against PostgreSQL coordinate "
            "epoch {1} but the source now reports {2} — the cluster was restored "
            "(PITR/timeline change) or the extract points at a different cluster. "
            "LSN positions across epochs are not comparable, so refusing to "
            "dedup/append. Archive the trail directory or run `a2h extract {0} "
            "--drop --purge-trail` (archiving also resets binlog.pos/mssql_lsn.pos/"
            "sqlite_state.json and triggers a new trail_id resetting the apply "
            "cursor to 0 — safe because keyed apply is idempotent), then re-run "
            "the extract.".format(name, prev, identity))


def _drop_already_trailed(trail: Trail, records: List[ChangeRecord],
                          since_key: Optional[Tuple[int, int]] = (0, 0)) -> List[ChangeRecord]:
    """Drop captured records already durably in the trail (extract-start dedup).

    A log-based extract can crash between ``trail.append`` and its position write;
    the next run then re-reads the same source events (the server-side cursor —
    binlog pos file / logical slot — was not advanced) and would append them a
    second time. A duplicate line is not harmless for a keymove even with the K1
    barrier (a second keymove line re-opens the impostor), so we drop any captured
    record whose ``source_pos`` orders ``<=`` the last COMPLETE one already in the
    trail. The comparison is over the total order of :func:`source_pos_key`, so a
    prefix crash that trailed only some rows of one multi-row event (all sharing a
    base coordinate) re-appends exactly the never-trailed remainder — a plain-int
    coordinate would have dropped that tail forever. No-op for legacy trails /
    sources without per-event positions (last pos ``None``, or a record whose
    ``source_pos`` is ``None``), keeping their behavior byte-identical.

    ``since_key`` is the durable resume coordinate this capture started from. The
    crash-window overlap can only cover ``(since, tail]``: when the trail tail
    orders BELOW ``since`` there is no window at all — the tail is either from an
    older, already-pos-advanced batch or (after an operator re-anchor) from a
    different binlog coordinate epoch whose encodings are not comparable — and
    dedup must not run, or it would silently discard genuinely new events
    (captured=0 forever). Pass ``None`` for a fresh anchor (no resume coordinate):
    a fresh anchor starts at the source's CURRENT position and can never re-read
    old events, so nothing is dropped (the epoch sanity check for that case lives
    in :func:`_require_same_epoch`). The default ``(0, 0)`` means "the window is
    always valid" (the PG slot resume path, and the pure drop-mechanics tests).
    """
    if since_key is None:
        return records
    last_key = source_pos_key(trail.last_source_pos())
    if last_key is None or last_key < since_key:
        return records
    # A record whose position has no key (absent OR malformed) can't be ordered
    # and is never dropped — dropping on malformed would turn a codec bug into
    # silent data loss.
    kept = []
    for r in records:
        key = source_pos_key(r.source_pos)
        if key is None or key > last_key:
            kept.append(r)
    return kept


def _require_same_epoch(trail: Trail, end_key: Optional[Tuple[int, int]],
                        name: str, hint: str) -> None:
    """Fail closed when the trail tail orders AHEAD of the capture stream's end.

    That ordering is impossible within one coordinate epoch (positions only
    grow), so it means the source's coordinate space restarted underneath a
    surviving trail: MySQL ``RESET MASTER`` / binlog basename change / failover
    to lower-numbered files after the operator re-anchored, or a PostgreSQL
    restore/PITR rewind. Comparing across epochs is meaningless — silently
    continuing would either drop every new event as "already trailed" or let
    stale tail positions poison future dedup — so make the operator resolve the
    epoch break explicitly (archiving the old trail is safe: apply is idempotent
    and the replicat cursor lives in the registry, not the trail).
    """
    if end_key is None:
        return
    tail_key = source_pos_key(trail.last_source_pos())
    # Compare BASE coordinates only: rows of a multi-row event share the event's
    # end coordinate as their base with seq 0..n, so a tail of (P, 2) is NOT
    # ahead of a stream end keyed (P, 0) — that is the normal state right after
    # capturing a multi-row event. Only a strictly greater base is impossible
    # within one epoch.
    if tail_key is not None and tail_key[0] > end_key[0]:
        raise Any2HeliosError(
            "CDC extract {0!r}: the trail's last position {1} orders AHEAD of the "
            "source's current stream end {2} — the source's coordinate space has "
            "restarted (e.g. {3}). Refusing to dedup/append across coordinate "
            "epochs. Archive the trail directory or run `a2h extract {0} "
            "--drop --purge-trail` to start a fresh epoch (archiving also resets "
            "binlog.pos/mssql_lsn.pos/sqlite_state.json and assigns a new trail_id "
            "so the replicat resets its apply cursor to 0 — safe because keyed "
            "apply is idempotent), then re-run the extract.".format(name, tail_key, end_key, hint))


def _capture_set(schema_ir, prev: Optional[Extract]):
    """Resolve (capture_tables, new_tables) for this cycle (tier-2 H2).

    The capture set is **pinned** to the registry: a brand-new extract captures
    every current table (nothing is pinned yet); a routine cycle captures only the
    tables already registered, so a table that appeared in the source *after*
    registration is NOT silently absorbed — it is reported as ``new_tables`` and
    warned each cycle. ``--refresh-tables`` is the explicit verb that snapshot-loads
    and then adopts those new tables (this cycle still captures only the pinned set,
    so the snapshot lands before the new tables' first captured events next cycle).
    """
    current_names = [t.name for t in schema_ir.tables]
    if prev is None:
        return list(schema_ir.tables), []
    pinned = set(prev.tables)
    new_tables = sorted(set(current_names) - pinned)
    capture_tables = [t for t in schema_ir.tables if t.name in pinned]
    return capture_tables, new_tables


def _snapshot_start_seq(records: List[ChangeRecord], base: Optional[int],
                        tail_key: Optional[Tuple[int, int]] = None) -> int:
    """Lowest snapshot ``seq`` (at ``base``) that cannot collide with a record this
    cycle already captured (tier-2 M1).

    The cycle's last captured event tags its rows ``[base, 0..k]`` at the SAME
    ``base`` the snapshot uses (the advance coordinate). Starting the snapshot at
    ``seq 0`` would reuse those keys, so a snapshot row could order at-or-below an
    already-captured event row — the trail tail would then stop being monotonic and
    a crash-window re-capture would re-append the event's higher-seq rows past
    dedup (a duplicate row, possibly a duplicate keymove). Start ABOVE the maximum
    ``seq`` any captured record used at this base (a bare-int position counts as
    ``seq 0``); ``-1 + 1 == 0`` when nothing shares the base. ``base is None``
    (a source without per-event positions) has no dedup and starts at 0.

    ``tail_key`` is the DURABLE trail tail's position key (post-append): the
    cycle's records list alone is not enough, because extract-start dedup may
    have dropped every re-captured record (prior crash between append and pos
    write) — the rows already in the trail at this base then still occupy
    ``[base, 0..k]`` even though *records* is empty. The tail is ground truth;
    fold it in so snapshot seqs stay strictly above anything durable."""
    if base is None:
        return 0
    mx = -1
    for r in records:
        key = source_pos_key(r.source_pos)
        if key is not None and key[0] == base:
            mx = max(mx, key[1])
    if tail_key is not None and tail_key[0] == base:
        mx = max(mx, tail_key[1])
    return mx + 1


def _snapshot_tables(adapter, trail: Trail, schema_name: str, schema_ir,
                     table_names: List[str], base: Optional[int],
                     start_seq: int = 0, chunk: int = 10_000) -> Tuple[int, List[str]]:
    """Snapshot-load the current rows of *table_names* into the trail as INSERT
    records (tier-2 H2 ``--refresh-tables``), returning ``(rows, skipped)``.

    Rows are appended in bounded chunks of *chunk* (the ``[cdc] apply_batch``, not a
    hardcode). Each record is tagged with a ``source_pos`` of ``[base, seq]``
    (``base`` = the cycle's advance coordinate) starting at *start_seq* so the trail
    tail keeps a comparable position ABOVE the cycle's captured records and
    extract-start dedup stays enabled and monotonic on the next routine cycle; when
    the source has no per-event coordinate (``base is None``, e.g. Oracle SCN) the
    records carry none, matching that source's other records. PK-less tables cannot
    be keyed and are skipped.
    """
    by_name = {t.name: t for t in schema_ir.tables}
    rows = 0
    skipped: List[str] = []
    seq = start_seq
    buf: List[ChangeRecord] = []
    for tname in table_names:
        t = by_name.get(tname)
        if t is None:
            continue
        if not (t.primary_key and t.primary_key.columns):
            skipped.append(tname)
            continue
        cols = [c.name for c in t.columns]
        for row in adapter.stream_rows(t, cols):
            after = {c: row[i] for i, c in enumerate(cols)}
            key = {pk: after[pk] for pk in t.primary_key.columns}
            pos = None if base is None else [base, seq]
            seq += 1
            buf.append(ChangeRecord(op=INSERT, schema=schema_name, table=t.name,
                                    key=key, after=after, source_pos=pos))
            if len(buf) >= chunk:
                rows += trail.append(buf)
                buf = []
    if buf:
        rows += trail.append(buf)
    return rows, skipped


def run_extract(
    cfg,
    name: str,
    refresh_tables: bool = False,
    mode: Optional[str] = None,
) -> Dict[str, object]:
    from ..config.store import build_source_adapter
    from ..constants import SourceDialect

    cap_batch = cfg.cdc.capture_batch
    reg = CdcRegistry(_registry_path(cfg))
    try:
        # The registry (a SQLite connection) is already open; close it if building
        # OR connecting the source fails, before the try/finally that would close
        # both is entered — otherwise a failed extract leaks the registry handle.
        # Covers a builder failure (e.g. a missing optional driver import) too, not
        # just the connect.
        adapter = build_source_adapter(cfg)
        adapter.connect()
    except BaseException:
        reg.close()
        raise
    try:
        schema_ir = adapter.introspect_schema(cfg.source.schema)
        excluded_internal = list(getattr(schema_ir, "excluded_internal_tables", ()) or ())
        schema_name = cfg.source.schema or schema_ir.name
        current_names = [t.name for t in schema_ir.tables]
        # Fail closed on comma-bearing table names AT CYCLE START — before any
        # capture or snapshot work. The registry's tables_csv storage cannot
        # hold them, and discovering that only at the post-snapshot adopt
        # (inside reg.register) would bloat the trail with a full snapshot on
        # every wedged --refresh-tables retry.
        _reject_comma_table_names(current_names)
        prev = reg.get(name)
        # Pin the capture set to the registry; detect tables that appeared later.
        capture_tables, new_tables = _capture_set(schema_ir, prev)
        # Ensure the entry exists and refresh the schema, but adopt the full table
        # set ONLY on the first run (there is nothing pinned yet and no snapshot to
        # land). A ``--refresh-tables`` run does NOT adopt here — adoption is
        # deferred until AFTER its snapshot is durably in the trail (B3), so a
        # failure in between never pins a table with no snapshot.
        reg.register(name, schema_name, current_names, adopt_tables=(prev is None))
        ext = reg.get(name)
        assert ext is not None
        trail = Trail(_trail_dir(cfg, name), rotate_mb=cfg.cdc.trail_rotate_mb)

        if cfg.source.dialect is SourceDialect.MYSQL:
            # Log-based capture: real I/U/D from the binlog. Cursor is the binlog
            # coordinate, persisted in a small pos file alongside the trail.
            from .sources.mysql_binlog import MySqlBinlogSource

            posf = _binlog_pos_file(cfg, name)
            # read_pos returns None only when the file has NEVER existed (fresh
            # extract -> anchor at current). An existing-but-empty/corrupt file
            # raises (fail closed) rather than silently re-anchoring and skipping
            # everything since the last durable cursor.
            since = read_pos(posf)
            mysql_source = MySqlBinlogSource(cfg.source.to_dsn(), schema_name, capture_tables)
            records, new_pos = mysql_source.capture(since or "", limit=cap_batch)
            # An empty anchor means capture could not read a binlog coordinate
            # (SHOW BINARY LOG STATUS / SHOW MASTER STATUS returned nothing): the
            # source has binary logging off, or the user lacks REPLICATION CLIENT.
            # Fail closed — do NOT append or persist. Writing an empty pos file
            # would let this run "succeed", then make every later run abort on the
            # empty/corrupt cursor. (Mirrors the PG `if new_lsn:` guard, but raises
            # because for MySQL the pos file IS the durable cursor.)
            if not new_pos:
                raise Any2HeliosError(
                    "MySQL CDC extract {!r}: could not read a binlog coordinate to anchor "
                    "at. The source has binary logging disabled (log_bin=OFF) or the "
                    "connecting user lacks REPLICATION CLIENT. Enable log_bin with "
                    "binlog_format=ROW and grant REPLICATION CLIENT/SLAVE, then re-run the "
                    "extract. Refusing to persist an empty position (that would make every "
                    "later run abort on a corrupt cursor).".format(name))
            # Self-heal a torn tail (a crashed prior append that persisted a prefix
            # ending mid-line) BEFORE dedup, so dedup keys off the last COMPLETE
            # record rather than the torn fragment. The healed-away events were not
            # covered by the durable pos file, so re-capture + dedup restores them.
            trail.heal_torn_tail()
            # Extract-start dedup: if a previous run crashed after appending but
            # before the pos write, this re-read overlaps the trail's tail. Drop
            # the already-trailed events so no duplicate binlog line is appended.
            # The dedup window only exists when we RESUMED from a durable pos
            # (since); a fresh anchor starts at the current coordinate and never
            # re-reads — but its trail tail must not order ahead of the stream
            # end, or the coordinate space restarted (RESET MASTER / basename
            # change / failover) and dedup math is meaningless: fail closed.
            if since:
                records = _drop_already_trailed(trail, records,
                                                since_key=_mysql_coord_key(since))
            else:
                _require_same_epoch(
                    trail, _mysql_coord_key(new_pos), name,
                    "RESET MASTER / RESET BINARY LOGS, a log_bin basename change, "
                    "or failover to a server with lower binlog numbering")
            captured = trail.append(records)
            # Snapshot-load newly-adopted tables AFTER the captured events, tagged
            # at the advance coordinate (seqs ABOVE the captured records' — M1) so
            # the trail tail stays ordered for dedup; adopt only after the snapshot
            # lands (B3).
            snap_rows, snap_skipped = _snapshot_and_adopt(
                cfg, reg, name, refresh_tables, new_tables, adapter, trail,
                schema_name, schema_ir, current_names, _mysql_coord_base(new_pos),
                records)
            captured += snap_rows
            # Persist the advanced cursor atomically (temp + fsync + os.replace)
            # only AFTER the records are durably in the trail, so a crash re-reads
            # from the old cursor rather than losing the window.
            write_pos_atomic(posf, new_pos)
            return {"captured": captured, "watermark": new_pos,
                    "since": since or "(current)", "skipped": snap_skipped, "mode": "binlog",
                    "new_tables": new_tables, "snapshotted": snap_rows,
                    "excluded_internal_tables": excluded_internal}

        if cfg.source.dialect is SourceDialect.POSTGRESQL:
            # Log-based capture via PostgreSQL logical decoding (test_decoding):
            # real I/U/D, deletes included. Peek -> persist to trail -> advance the
            # slot, so a crash re-reads rather than loses changes. The slot is the
            # durable server-side cursor; we mirror its LSN into the pos file for
            # display + `a2h status`.
            from .sources.postgres_logical import PostgresLogicalSource, slot_name

            pg_source = PostgresLogicalSource(adapter, schema_name, capture_tables, name)
            has_legacy_state = prev is not None and (
                prev.watermark > 0
                or prev.apply_cursor > 0
                or os.path.exists(_binlog_pos_file(cfg, name))
                or os.path.exists(_pg_epoch_file(cfg, name))
                or bool(trail.segment_paths())
            )
            if ext.slot_name:
                sname = ext.slot_name
                slot_owned = True
            elif has_legacy_state:
                # Pre-1.7.1 extract: keep legacy slot name and persist ownership.
                sname = slot_name(name)
                slot_owned = True
                reg.set_slot_name(name, sname)
            else:
                # Brand-new extract: hash project identity into the slot name and
                # refuse adopting a pre-existing foreign slot (A2H-X06).
                proj_id = os.path.realpath(cfg.options.output_dir)
                sname = slot_name(name, project_id=proj_id)
                slot_owned = False
            pmap_path = _pg_partition_map_file(cfg, name)
            raw_pmap = _load_json_file(pmap_path)
            pmap = (
                {str(k): str(v) for k, v in raw_pmap.items()}
                if isinstance(raw_pmap, dict)
                else {}
            )
            has_rt_state = hasattr(pg_source, "set_runtime_state")
            if has_rt_state:
                pg_source.set_runtime_state(
                    slot=sname, allow_existing=slot_owned, partition_map=pmap
                )
            # LSNs are only comparable within one cluster lifetime + timeline.
            # Check the coordinate-space identity BEFORE peeking: a PITR restore
            # or a different cluster can emit new LSNs that straddle the stale
            # trail tail, which the LSN-order guard below cannot distinguish from
            # a legitimate crash-window overlap (dedup would silently drop the
            # genuinely new changes).
            _require_matching_epoch_identity(
                _pg_epoch_file(cfg, name), pg_source.epoch_identity(), name)
            if has_rt_state and not slot_owned:
                # Create our owned slot before peeking and persist its name right
                # away so a failure in peek does not orphan it on retry.
                pg_source.ensure_slot()
                reg.set_slot_name(name, pg_source.slot)
            records, new_lsn, skipped = pg_source.capture(limit=cap_batch)
            if has_rt_state and not ext.slot_name:
                reg.set_slot_name(name, pg_source.slot)
            cur_pmap = getattr(pg_source, "partition_map", None)
            if isinstance(cur_pmap, dict) and cur_pmap:
                _write_json_atomic(pmap_path, cur_pmap)
            skipped_rels = dict(getattr(pg_source, "last_skipped_relations", None) or {})
            # Self-heal a torn tail before dedup (see the MySQL branch): a crashed
            # prior append leaves an unterminated fragment whose LSN was never
            # slot-advanced, so truncating it and re-peeking restores it once.
            trail.heal_torn_tail()
            # A crash between the append below and the slot advance re-peeks the
            # same changes next run (the slot is non-consuming until advanced), so
            # drop any whose LSN is already at the trail's tail before re-appending.
            # The slot IS the durable resume coordinate (always "resumed"), so the
            # dedup window is always valid — but a trail tail ordering ahead of the
            # peeked stream end means the cluster's LSN space rewound (restore /
            # PITR): fail closed rather than compare across epochs.
            _require_same_epoch(
                trail, _pg_coord_key(new_lsn) if new_lsn else None, name,
                "a restore from backup / PITR rewind, or pointing the extract at a "
                "different cluster with the same trail directory")
            records = _drop_already_trailed(trail, records)
            captured = trail.append(records)
            pg_source.advance(new_lsn)
            # Snapshot-load newly-adopted tables AFTER the captured events (and the
            # slot advance), tagged at the advance LSN with seqs ABOVE the captured
            # records' (M1) so dedup stays ordered; adopt only after the snapshot
            # lands (B3).
            snap_rows, snap_skipped = _snapshot_and_adopt(
                cfg, reg, name, refresh_tables, new_tables, adapter, trail,
                schema_name, schema_ir, current_names, _pg_coord_base(new_lsn),
                records)
            captured += snap_rows
            # The slot is the durable cursor; this file only mirrors the LSN for
            # display/`a2h status`. Still write it atomically so it never shows a
            # torn value.
            posf = _binlog_pos_file(cfg, name)
            if new_lsn:
                write_pos_atomic(posf, new_lsn)
            return {"captured": captured, "watermark": new_lsn or "(slot)",
                    "since": "(slot)", "skipped": skipped + snap_skipped, "mode": "logical",
                    "new_tables": new_tables, "snapshotted": snap_rows,
                    "skipped_relations": skipped_rels,
                    "excluded_internal_tables": excluded_internal}

        if cfg.source.dialect is SourceDialect.SQLITE:
            from .sources.sqlite_snapshot import SqliteSnapshotSource

            sqlite_source = SqliteSnapshotSource(
                adapter, schema_name, capture_tables, _sqlite_state_file(cfg, name)
            )
            trail.heal_torn_tail()
            eff_since = max(int(ext.watermark), _sqlite_trail_tail_base(trail))
            records, new_watermark, skipped = sqlite_source.capture(eff_since)
            records = _drop_already_trailed(trail, records)
            captured = trail.append(records)
            snap_rows, snap_skipped = _snapshot_and_adopt(
                cfg, reg, name, refresh_tables, new_tables, adapter, trail,
                schema_name, schema_ir, current_names, new_watermark, records,
            )
            captured += snap_rows
            if refresh_tables and new_tables:
                adopted_set = set(new_tables)
                sqlite_source.adopt_tables_into_state(
                    [t for t in schema_ir.tables if t.name in adopted_set]
                )
            sqlite_source.save_state()
            reg.set_watermark(name, new_watermark)
            return {
                "captured": captured,
                "watermark": new_watermark,
                "since": eff_since,
                "skipped": skipped + snap_skipped,
                "mode": "sqlite_diff",
                "new_tables": new_tables,
                "snapshotted": snap_rows,
                "excluded_internal_tables": excluded_internal,
            }

        if cfg.source.dialect is SourceDialect.MSSQL:
            from .sources.mssql_cdc import MssqlCdcSource

            posf = _mssql_lsn_pos_file(cfg, name)
            since = read_pos(posf)
            inst_path = _mssql_instances_file(cfg, name)
            raw_inst = _load_json_file(inst_path)
            known_inst: Optional[Set[str]]
            if isinstance(raw_inst, list):
                known_inst = {str(x).lower() for x in raw_inst}
            elif since:
                known_inst = None
            else:
                known_inst = set()
            mssql_source = MssqlCdcSource(
                adapter, schema_name, capture_tables, known_instances=known_inst
            )
            records, new_lsn, skipped = mssql_source.capture(since or "", limit=cap_batch)
            trail.heal_torn_tail()
            if since:
                records = _drop_already_trailed(trail, records, since_key=_mssql_coord_key(since))
            else:
                _require_same_epoch(
                    trail,
                    _mssql_coord_key(new_lsn) if new_lsn else None,
                    name,
                    "a SQL Server restore or CDC re-enable with lower LSN numbering",
                )
            captured = trail.append(records)
            snap_rows, snap_skipped = _snapshot_and_adopt(
                cfg, reg, name, refresh_tables, new_tables, adapter, trail,
                schema_name, schema_ir, current_names,
                _mssql_coord_base(new_lsn) if new_lsn else None,
                records,
            )
            captured += snap_rows
            if new_lsn:
                write_pos_atomic(posf, new_lsn)
                merged_inst = set(known_inst or set()) | set(mssql_source.seen_instances)
                if merged_inst:
                    _write_json_atomic(inst_path, sorted(merged_inst))
            return {
                "captured": captured,
                "watermark": new_lsn or "(cdc)",
                "since": since or "(current)",
                "skipped": skipped + snap_skipped,
                "mode": "mssql_cdc",
                "new_tables": new_tables,
                "snapshotted": snap_rows,
                "excluded_internal_tables": excluded_internal,
            }

        resolved_mode = (mode or getattr(getattr(cfg, "cdc", None), "mode", "auto") or "auto").strip().lower()
        if cfg.source.dialect is SourceDialect.ORACLE and resolved_mode == "logminer":
            from .sources.oracle_logminer import OracleLogMinerSource

            lm_source = OracleLogMinerSource(adapter, schema_name, capture_tables)
            _require_matching_epoch_identity(
                _oracle_logminer_epoch_file(cfg, name), lm_source.epoch_identity(), name
            )
            records, new_scn, skipped = lm_source.capture(ext.watermark, limit=cap_batch)
            trail.heal_torn_tail()
            _require_same_epoch(
                trail,
                source_pos_key(new_scn) if new_scn else None,
                name,
                "an Oracle RESETLOGS / PITR restore, or pointing the extract at a different database",
            )
            if ext.watermark > 0:
                records = _drop_already_trailed(trail, records, since_key=source_pos_key(ext.watermark))
            captured = trail.append(records)
            snap_rows, snap_skipped = _snapshot_and_adopt(
                cfg, reg, name, refresh_tables, new_tables, adapter, trail,
                schema_name, schema_ir, current_names,
                new_scn if new_scn else None,
                records,
            )
            captured += snap_rows
            reg.set_watermark(name, new_scn)
            return {
                "captured": captured,
                "watermark": new_scn,
                "since": ext.watermark,
                "skipped": skipped + snap_skipped,
                "mode": "logminer",
                "new_tables": new_tables,
                "snapshotted": snap_rows,
                "excluded_internal_tables": excluded_internal,
            }

        # Default: Oracle SCN-watermark capture.
        oracle_source = OracleScnSource(adapter, schema_name, capture_tables)
        records, new_watermark, skipped = oracle_source.capture(ext.watermark)
        captured = trail.append(records)
        # Oracle rows carry no per-event coordinate (dedup is disabled for the
        # idempotent SCN source), so snapshot records carry none either (base=None);
        # adopt only after the snapshot lands (B3).
        snap_rows, snap_skipped = _snapshot_and_adopt(
            cfg, reg, name, refresh_tables, new_tables, adapter, trail,
            schema_name, schema_ir, current_names, None, records)
        captured += snap_rows
        reg.set_watermark(name, new_watermark)
        return {"captured": captured, "watermark": new_watermark,
                "since": ext.watermark, "skipped": skipped + snap_skipped, "mode": "scn",
                "new_tables": new_tables, "snapshotted": snap_rows,
                "excluded_internal_tables": excluded_internal}
    finally:
        adapter.close()
        reg.close()


def _snapshot_and_adopt(cfg, reg, name: str, refresh_tables: bool, new_tables: List[str],
                        adapter, trail: Trail, schema_name: str, schema_ir,
                        current_names: List[str], base: Optional[int],
                        records: List[ChangeRecord]) -> Tuple[int, List[str]]:
    """Snapshot newly-adopted tables into the trail, THEN adopt them (tier-2 H2/B3).

    Ordering is load-bearing: the snapshot rows are appended durably to the trail
    FIRST and the registry adopts the new tables ONLY after that append succeeds. A
    crash in between leaves the tables still "new" (unadopted), so the next
    ``--refresh-tables`` re-snapshots them — the idempotent upsert apply tolerates
    the duplicate snapshot rows (an at-least-once window). Adopting first (the bug)
    would pin the tables with no snapshot on any failure, and the new-table warning
    would never fire again.
    """
    if not (refresh_tables and new_tables):
        return 0, []
    chunk = cfg.cdc.apply_batch if cfg.cdc.apply_batch and cfg.cdc.apply_batch > 0 else 10_000
    # The durable tail (post-append) is the collision ground truth: when dedup
    # dropped every re-captured record, the records list is empty but the trail
    # still holds [base, 0..k] rows from the crashed prior cycle.
    start_seq = _snapshot_start_seq(records, base,
                                    tail_key=source_pos_key(trail.last_source_pos()))
    snap_rows, snap_skipped = _snapshot_tables(
        adapter, trail, schema_name, schema_ir, new_tables, base, start_seq, chunk)
    # Adopt only now that the snapshot rows are durably in the trail.
    reg.register(name, schema_name, current_names, adopt_tables=True)
    return snap_rows, snap_skipped


def _mysql_coord_base(coord: str) -> Optional[int]:
    key = _mysql_coord_key(coord)
    return key[0] if key else None


def _pg_coord_base(lsn: str) -> Optional[int]:
    if not lsn:
        return None
    key = _pg_coord_key(lsn)
    return key[0] if key else None


def _mysql_coord_parts(coord: str) -> Optional[Tuple[int, int]]:
    """``(file_index, byte_pos)`` of a ``<base>.<NNNNNN>:<pos>`` binlog coordinate,
    or ``None`` if it cannot be parsed. Unlike :func:`_mysql_coord_base` this keeps
    the file index and byte offset SEPARATE, so lag can report them independently
    (a raw encoded delta across a file rollover is meaningless — it mixes a
    ``file-index << 48`` jump with a byte offset)."""
    log_file, _, log_pos = (coord or "").rpartition(":")
    if not log_file or not log_pos.isdigit():
        return None
    _, _, num = log_file.rpartition(".")
    try:
        return (int(num), int(log_pos))
    except ValueError:
        return None


def _mysql_binlog_behind(current: Optional[str],
                         trailed: Optional[str]) -> Tuple[Optional[int], Optional[int]]:
    """``(files_behind, bytes_behind)`` of *trailed* relative to the head *current*.

    Byte offsets only compare within one binlog file, so: same file -> the true
    byte delta and ``files_behind=0``; across a rollover -> ``bytes_behind`` is the
    head's own offset within its file (a lower bound on the WAL still to read) and
    ``files_behind`` counts the whole files in between. ``(None, None)`` when either
    coordinate is missing/unparseable."""
    cur = _mysql_coord_parts(current) if current else None
    tr = _mysql_coord_parts(trailed) if trailed else None
    if cur is None or tr is None:
        return None, None
    files_behind = cur[0] - tr[0]
    bytes_behind = (cur[1] - tr[1]) if files_behind == 0 else cur[1]
    return files_behind, bytes_behind


# Source dialects whose capture is log-based (real I/U/D events, deletes
# included), so a key-set delete reconcile is redundant AND races the keymove:
# when the source has moved a PK but the keymove is not yet applied, reconcile
# would delete the old-key row and the later keymove would then insert a partial
# (TOAST-omitting) image at the new key -> silent TOAST loss with no crash. These
# sources therefore default reconcile OFF; snapshot sources (Oracle SCN, which
# cannot observe deletes) default it ON.
_LOG_BASED_DIALECTS = frozenset({"mysql", "postgresql", "sqlite", "mssql"})


def _default_reconcile_deletes(cfg) -> bool:
    """Mode-aware default for delete reconciliation (not a hardcode): OFF for
    log-based sources (they carry explicit DELETE events, and reconcile races the
    keymove), ON for snapshot sources (Oracle SCN watermark can't see deletes)."""
    dialect = getattr(cfg.source.dialect, "value", cfg.source.dialect)
    if dialect in _LOG_BASED_DIALECTS:
        return False
    mode = (getattr(getattr(cfg, "cdc", None), "mode", "auto") or "auto").strip().lower()
    if dialect == "oracle" and mode == "logminer":
        return False
    return True


def _txn_apply_enabled(cfg, caps) -> bool:
    """Whether per-source-transaction atomic apply is active this run (P2 slice 3).

    ``[cdc] txn_apply`` gates it: ``off`` disables it everywhere (legacy per-record
    keymove-barrier apply); ``auto`` (default) / ``on`` enable it ONLY when the live
    capability probe confirms the target services multi-statement transactions
    atomically. A txn-incapable target (or an unknown/garbled banner) therefore keeps
    the barrier path — the fallback is always correct, just per-record. Records that
    carry no ``txn_id`` (Oracle SCN source, or a pre-upgrade trail) still go through
    the barrier even when this is enabled, so the decision composes per-record in
    :func:`_segment_for_apply`.
    """
    mode = (getattr(cfg.cdc, "txn_apply", "auto") or "auto").strip().lower()
    if mode == "off":
        return False
    return bool(getattr(caps, "multi_statement_txn", False))


def _read_txn_aligned(trail: Trail, start: int, limit: Optional[int],
                      enabled: bool) -> Tuple[List[ChangeRecord], int]:
    """Read the next apply chunk, never SPLITTING a source transaction at its edge and
    never HANDING BACK an uncertified (partial) trailing transaction.

    Two compositions layered on plain :meth:`Trail.read` (which bounds a chunk at
    ``limit`` LINES and could otherwise cut a source transaction in half):

    * **Overshoot** — when the chunk's last record still belongs to an ongoing tagged
      transaction, extend the read until that ``txn_id`` changes or the trail ends, so
      a transaction's records land whole in one chunk (a single transaction larger than
      ``apply_batch`` is applied whole — the documented per-txn overshoot). Only
      meaningful when bounded; an unbounded read (``limit is None``) already read the
      whole remaining slice.
    * **Certified-complete hold** — a tagged trailing run is atomic-eligible ONLY when
      it is CERTIFIED complete: its last record carries ``txn_end`` (the source's
      per-transaction terminator) OR a record with a DIFFERENT ``txn_id`` already
      follows it in the durable trail. An unterminated tagged run at the very end of
      the durable trail (a buffered-writer flush that persisted the leading records but
      not the terminator, or a crash between flush and fsync) is an INCOMPLETE TAIL:
      it is EXCLUDED this run and the cursor is left BEFORE it — exactly like the
      torn-tail heal, but for a torn TXN rather than a torn line — so it is never
      atomically committed as a partial source transaction, nor half-applied via the
      barrier. It applies next run once its terminator (or the next txn) is durable.
      See :func:`_hold_incomplete_txn_tail`.

    A no-op (returns the raw read) when atomic apply is off or the chunk is empty.
    Assumes one trail line == one record within a chunk, the same invariant the
    per-chunk cursor math already relies on (``append`` writes exactly one line per
    record; there are no blank lines)."""
    records, next_cursor = trail.read(start, limit=limit)
    if not enabled or not records:
        return records, next_cursor
    # Overshoot: extend a bounded read so a source transaction is never split at the
    # chunk edge. (Unbounded reads already hold the whole remaining slice.)
    if limit is not None and records[-1].txn_id is not None:
        last_txn = records[-1].txn_id
        while True:
            more, nc = trail.read(next_cursor, limit=limit)
            if not more:
                break
            cut = len(more)
            for j, r in enumerate(more):
                if r.txn_id != last_txn:
                    cut = j
                    break
            if cut:
                records.extend(more[:cut])
            if cut < len(more):
                # A different txn_id starts at offset ``cut`` — the boundary. Stop and
                # set the cursor just past the last same-txn record (1 line == 1 record).
                next_cursor = next_cursor + cut
                break
            next_cursor = nc  # whole batch is still this txn; keep extending
    # Hold an uncertified (partial/pre-fsync) trailing transaction until it is durable.
    return _hold_incomplete_txn_tail(trail, records, next_cursor)


def _hold_incomplete_txn_tail(trail: Trail, records: List[ChangeRecord],
                              next_cursor: int) -> Tuple[List[ChangeRecord], int]:
    """Exclude an uncertified trailing tagged transaction from *records* (D2).

    The trailing group is the maximal run at the END of *records* sharing the last
    record's ``txn_id``. It is CERTIFIED complete — and returned unchanged — when:

    * the last record is untagged (``txn_id`` ``None``): not a transaction, applied
      per-record by the barrier, so there is nothing to hold; or
    * the last record carries ``txn_end`` (the source terminator): a whole txn; or
    * the durable trail already holds a record with a DIFFERENT ``txn_id`` right after
      ``next_cursor``: the group is followed by another transaction, hence complete.

    Otherwise the group is a partial trailing tail (its terminator was never durably
    written) and is REMOVED: the returned records stop before it and the cursor is
    rewound to its first line (one line == one record, no blank lines — the module-wide
    invariant), so a later run re-reads it once its terminator or the next txn lands.
    """
    if not records:
        return records, next_cursor
    last = records[-1]
    if last.txn_id is None or last.txn_end:
        return records, next_cursor
    # Not terminated: certified only if a DIFFERENT txn_id is already durably next.
    nxt, _ = trail.read(next_cursor, limit=1)
    if nxt and nxt[0].txn_id != last.txn_id:
        return records, next_cursor
    # Uncertified trailing tail — hold it: drop the whole trailing same-txn run and
    # rewind the cursor to its first line so it applies next run (once complete).
    tid = last.txn_id
    k = len(records)
    while k > 0 and records[k - 1].txn_id == tid:
        k -= 1
    held = len(records) - k
    return records[:k], next_cursor - held


def _segment_for_apply(records: List[ChangeRecord], rep,
                       enabled: bool) -> Iterator[Tuple[str, List[ChangeRecord]]]:
    """Split a chunk into ordered ``("atomic", group)`` / ``("barrier", run)`` segments.

    An ``atomic`` segment is a maximal run of consecutive records sharing one
    non-``None`` ``txn_id`` whose whole group is **keymove-free** — applied in ONE
    target transaction by :meth:`Replicat.apply_txn`. Everything else (untagged/legacy
    records, and any source transaction that CONTAINS a primary-key move) coalesces
    into ``barrier`` runs applied by :meth:`Replicat.apply_barriered` — the keymove
    barrier stays fully intact for those. Order is preserved exactly, so a
    barrier-then-atomic-then-barrier chunk applies in trail order. When atomic apply
    is disabled the whole chunk is one barrier segment (today's behaviour, unchanged).
    """
    if not enabled or not records:
        if records:
            yield ("barrier", records)
        return
    i, n = 0, len(records)
    barrier: List[ChangeRecord] = []
    while i < n:
        tid = records[i].txn_id
        if tid is not None:
            k = i
            while k < n and records[k].txn_id == tid:
                k += 1
            group = records[i:k]
            if not any(rep._is_keymove(r) for r in group):
                if barrier:
                    yield ("barrier", barrier)
                    barrier = []
                yield ("atomic", group)
                i = k
                continue
            # A keymove-bearing transaction: keep it on the barrier path.
            barrier.extend(group)
            i = k
            continue
        barrier.append(records[i])
        i += 1
    if barrier:
        yield ("barrier", barrier)


def run_replicat(
    cfg,
    name: str,
    reconcile_deletes: Optional[bool] = None,
    *,
    target_driver: Optional[Any] = None,
) -> Dict[str, object]:
    from ..config.store import build_source_adapter, build_target_driver, connect_both
    from ..constants import Edition

    # ``None`` means "no explicit --reconcile-deletes/--no-deletes": pick the
    # source-mode-aware default. An explicit True/False from the CLI/MCP wins,
    # so --reconcile-deletes still forces the reconcile on a log-based source
    # (with the documented lag-race caveat).
    if reconcile_deletes is None:
        reconcile_deletes = _default_reconcile_deletes(cfg)

    reg = CdcRegistry(_registry_path(cfg))
    try:
        ext = reg.get(name)
        if ext is None:
            raise Any2HeliosError("no such extract '{}'; run `a2h extract {}` first".format(name, name))
        # Keep the source open: it supplies the apply-side schema (PKs/columns) and,
        # for delete reconciliation, the current key set. Connect source then target;
        # if the target connect fails, the already-open source is closed before we
        # propagate (a long-running server otherwise leaks a source socket per failed
        # replicat — the inner try/finally that closes both is not entered yet).
        adapter = build_source_adapter(cfg)
        target = target_driver if target_driver is not None else build_target_driver(cfg)
        connect_both(adapter, target)
        try:
            # Gate the apply on a live capability probe: refuse editions whose
            # keyed upsert can't run, with a clear message instead of a cryptic
            # mid-apply SQL error.
            caps = target.probe_capabilities()
            if caps.edition is Edition.NANO:
                ver = _version_tuple(caps.server_version)
                if ver is None or ver < _NANO_MIN_CDC_VERSION:
                    raise Any2HeliosError(
                        "CDC apply (replicat) on HeliosDB-Nano requires >= {}: before "
                        "that, INSERT ... ON CONFLICT DO UPDATE couldn't resolve a quoted "
                        "SET target and silently corrupted keyed upserts (#34). Detected "
                        "Nano version {!r}. Upgrade Nano, or use `a2h migrate` for a "
                        "one-shot load.".format(
                            ".".join(map(str, _NANO_MIN_CDC_VERSION)),
                            caps.server_version or "unknown"))
            schema_ir = adapter.introspect_schema(ext.schema)
            excluded_internal = list(getattr(schema_ir, "excluded_internal_tables", ()) or ())
            rep = Replicat(target, schema_ir, cfg.options.preserve_case)
            trail_dir = _trail_dir(cfg, name)
            trail = Trail(trail_dir, rotate_mb=cfg.cdc.trail_rotate_mb)
            apply_batch = cfg.cdc.apply_batch
            limit = apply_batch if apply_batch and apply_batch > 0 else None
            poison_retries = cfg.cdc.poison_retries
            poison_max = cfg.cdc.poison_max_per_run
            dead = DeadLetter(trail_dir)
            # Dedup dead-letters by source_pos across replays (a crash between the
            # dead-letter append and the cursor write would otherwise re-record a
            # poison record). Poison policy is off when poison_retries <= 0.
            dead_seen = dead.seen_source_positions() if poison_retries > 0 else set()
            poisoned = [0]

            def _poison_cb(chunk_start: int):
                # Factory: bind this chunk's start line so a dead-letter records the
                # failing record's actual trail cursor (chunk_start + its offset).
                def _cb(record, reason: str, offset: int) -> bool:
                    key = DeadLetter._pos_key(record)
                    if key is not None and key in dead_seen:
                        return False  # already dead-lettered on a prior (crashed) run
                    dead.append(record, reason, cursor=chunk_start + offset)
                    if key is not None:
                        dead_seen.add(key)
                    poisoned[0] += 1
                    # Mass-poison circuit breaker: a flood of dead-letters in one run
                    # is almost always an environment fault (wrong target / schema
                    # drift), not bad data. Fail closed so the operator investigates;
                    # the cursor for this chunk stays put (this raise propagates out).
                    if poison_max and poisoned[0] > poison_max:
                        raise Any2HeliosError(
                            "CDC replicat {!r}: dead-lettered {} record(s) in one run, "
                            "over the poison_max_per_run={} circuit breaker. A flood of "
                            "poison usually means a target/schema problem, not bad data — "
                            "refusing to keep parking records and advancing the cursor. "
                            "Inspect dead_letter.jsonl and the target, then re-run.".format(
                                name, poisoned[0], poison_max))
                    return True
                return _cb

            # Apply in memory-bounded chunks (tier-2 apply_batch): read up to `limit`
            # records, apply them, persist the exact per-chunk cursor, repeat. The
            # keymove barrier composes — within each chunk the cursor is persisted
            # just before and just after every keymove, so a keymove can only ever
            # REPLAY alone (never batched with a neighbour), the single op whose
            # replay is not target-state-idempotent. Each trail line is one record,
            # so ``start + consumed`` is the line the barrier has durably applied
            # through; the exact line cursor is persisted after each chunk.
            applied = 0
            read_total = 0
            warnings: List[str] = []

            def _flush_from(base_cursor: int, trail_id_val: Optional[str]):
                # Persist the per-keymove barrier cursor relative to this chunk's
                # start line (``base + consumed``). A factory so each chunk binds
                # its own start without a shared-closure loop-variable hazard.
                def _cb(consumed: int) -> None:
                    reg.set_apply_cursor(name, base_cursor + consumed, trail_id=trail_id_val)
                return _cb

            # Per-source-transaction atomic apply (P2 slice 3): when the target
            # proves multi-statement transactional atomicity and the trail carries
            # txn_ids, keymove-free source transactions apply atomically in one
            # target BEGIN/COMMIT (FK-ordering + all-or-nothing); everything else
            # (untagged/legacy records, keymove-bearing txns, txn-incapable targets)
            # keeps the per-record keymove barrier. Gated per-run + per-segment.
            txn_enabled = _txn_apply_enabled(cfg, caps)
            # The whole read/apply/persist loop runs under the exclusive trail
            # lock: the cursors it persists are GLOBAL line indices, so a purge
            # (or a purge-crash leftover) shifting the index space mid-run would
            # bake a wrong cursor into the registry. Reconcile any purge-crash
            # leftover FIRST — under the same lock — so this run never reads
            # double-counted indices (that deflation-skip was the B1 residual).
            with trail.exclusive("this replicat run"):
                trail.reconcile_purged()
                segs_exist = bool(trail.segment_paths())
                meta_exists = trail.meta_exists()
                cur_tid = trail.trail_id()
                if (
                    (ext.apply_cursor > 0 or ext.apply_trail_id is not None)
                    and segs_exist
                    and not meta_exists
                ):
                    raise Any2HeliosError(
                        "CDC trail {!r}: trail.meta is missing while apply cursor is {} — "
                        "cannot verify trail identity. Restore trail.meta from backup, or run "
                        "`a2h extract {} --drop --purge-trail` to reset cleanly.".format(
                            trail.dir, ext.apply_cursor, name
                        )
                    )
                if (
                    ext.apply_trail_id is not None
                    and cur_tid is not None
                    and ext.apply_trail_id != cur_tid
                ):
                    start = 0
                    reg.set_apply_cursor(name, 0, trail_id=cur_tid)
                    warnings.append(
                        "CDC trail {!r} identity changed ({} -> {}); reset apply cursor to 0 "
                        "(safe because keyed apply is idempotent).".format(
                            trail.dir, ext.apply_trail_id, cur_tid
                        )
                    )
                else:
                    start = ext.apply_cursor
                    if start > 0:
                        total_lines = trail.line_count()
                        if start > total_lines:
                            raise Any2HeliosError(
                                "CDC extract {!r}: apply cursor {} is past end of trail "
                                "({} line(s) in {!r}). Restore the missing trail segments, "
                                "or run `a2h extract {} --drop --purge-trail` to reset cleanly.".format(
                                    name, start, total_lines, trail.dir, name
                                )
                            )
                        if cur_tid is not None and ext.apply_trail_id is None:
                            reg.set_apply_cursor(name, start, trail_id=cur_tid)
                while True:
                    records, next_cursor = _read_txn_aligned(trail, start, limit, txn_enabled)
                    if not records:
                        if next_cursor != start:
                            # Only trailing blanks / an excluded torn tail remained —
                            # advance the cursor past them so we do not re-scan forever.
                            reg.set_apply_cursor(name, next_cursor, trail_id=cur_tid)
                        break
                    # Apply the chunk's segments in trail order. ``consumed`` is the
                    # chunk-relative record offset; the absolute line cursor is
                    # ``start + consumed`` (one line == one record within a chunk).
                    consumed = 0
                    for kind, seg in _segment_for_apply(records, rep, txn_enabled):
                        base = start + consumed
                        if kind == "atomic":
                            # One target transaction; the cursor advances only AFTER
                            # commit (apply_txn has no mid-txn flush), so persist the
                            # group's end line here — a crash before this re-applies
                            # the whole (idempotent) group.
                            a, w = rep.apply_txn(
                                seg, poison_retries=poison_retries,
                                on_poison=_poison_cb(start), base_consumed=consumed)
                            consumed += len(seg)
                            reg.set_apply_cursor(name, start + consumed, trail_id=cur_tid)
                        else:
                            # The barrier persists the cursor itself via on_flush
                            # (isolating each keymove), so no extra set here — a
                            # keymove-free barrier run flushes once at its end,
                            # byte-identical to the pre-slice-3 single-segment path.
                            a, w = rep.apply_barriered(
                                seg,
                                on_flush=_flush_from(base, cur_tid),
                                poison_retries=poison_retries,
                                on_poison=_poison_cb(base))
                            consumed += len(seg)
                        applied += a
                        warnings += w
                    read_total += len(records)
                    # Make the per-chunk cursor exact (covers any blank line that
                    # would make the record count trail the line count).
                    reg.set_apply_cursor(name, next_cursor, trail_id=cur_tid)
                    start = next_cursor
            deleted = 0
            if reconcile_deletes:
                deleted, dwarn = rep.reconcile_deletes(adapter, chunk_size=(limit or 0))
                warnings = warnings + dwarn
            if applied or deleted:
                from ..proxy.client import maybe_invalidate_proxy_cache

                maybe_invalidate_proxy_cache(cfg)
            return {"applied": applied, "deleted": deleted, "cursor": start,
                    "read": read_total, "warnings": warnings,
                    "dead_lettered": poisoned[0], "dead_letter_total": dead.count(),
                    "excluded_internal_tables": excluded_internal}
        finally:
            target.close()
            adapter.close()
    finally:
        reg.close()


def list_extracts(cfg) -> List[Extract]:
    path = _registry_path(cfg)
    if not os.path.exists(path):
        return []
    reg = CdcRegistry(path)
    try:
        return reg.list()
    finally:
        reg.close()


def dead_letter_count(cfg, name: str) -> int:
    """Number of poison records the replicat has parked for *name* (tier-2 H4)."""
    return DeadLetter(_trail_dir(cfg, name)).count()


def drop_extract(cfg, name: str, purge_trail: bool = False) -> Dict[str, object]:
    """Tear down an extract (tier-2 H3): drop the PG logical slot so it stops
    pinning WAL, remove the registry entry, and (only with *purge_trail*) delete
    the trail directory. Keeping the trail by default is safe — the apply cursor
    lives in the registry, so a re-registered extract would re-derive it — but a
    dropped registry entry means a fresh ``extract`` re-anchors, so purge the trail
    when you truly want a clean slate.
    """
    from ..config.store import build_source_adapter
    from ..constants import SourceDialect

    reg = CdcRegistry(_registry_path(cfg))
    dropped_slot = False
    try:
        ext = reg.get(name)
        if ext is None:
            raise Any2HeliosError(
                "no such extract '{}'; nothing to drop (see `a2h extracts`)".format(name))
        if cfg.source.dialect is SourceDialect.POSTGRESQL:
            from .sources.postgres_logical import PostgresLogicalSource, slot_name

            adapter = build_source_adapter(cfg)
            sname = ext.slot_name or slot_name(name)
            try:
                adapter.connect()
                # drop_slot returns True (dropped) / False (already absent) and
                # RAISES on a real failure — we must NOT swallow it, or a slot that
                # is still pinning WAL would vanish from `a2h extracts` while we
                # report success and remove the registry entry.
                pg_src = PostgresLogicalSource(adapter, ext.schema, [], name)
                if hasattr(pg_src, "set_runtime_state"):
                    pg_src.set_runtime_state(slot=sname)
                dropped_slot = pg_src.drop_slot()
            except Any2HeliosError:
                raise
            except Exception as e:  # noqa: BLE001
                raise Any2HeliosError(
                    "CDC extract {!r}: failed to drop its PostgreSQL replication slot "
                    "{!r}: {}. The slot may still be pinning WAL, so the registry entry "
                    "was NOT removed (it stays visible in `a2h extracts` / --lag). "
                    "Resolve the slot — it may still be active on another connection — "
                    "then retry --drop.".format(name, sname, e)) from e
            finally:
                try:
                    adapter.close()
                except Exception:  # noqa: BLE001
                    pass
        removed = reg.remove(name)  # only reached when the slot drop succeeded or was absent
    finally:
        reg.close()
    purged = False
    if purge_trail:
        import shutil

        d = _trail_dir(cfg, name)
        if os.path.isdir(d):
            shutil.rmtree(d)
            purged = True
    return {"name": name, "removed": removed, "dropped_slot": dropped_slot,
            "purged_trail": purged}


def purge_applied_segments(cfg, name: str) -> Dict[str, object]:
    """Delete fully-applied closed trail segments for *name* (tier-2 H5).

    Reads the extract's durable apply cursor and drops every closed segment whose
    lines are all at-or-below it (never the active segment, never past the
    cursor). Safe to run any time; a no-op when nothing is rotated/applied.
    """
    reg = CdcRegistry(_registry_path(cfg))
    try:
        ext = reg.get(name)
        if ext is None:
            raise Any2HeliosError(
                "no such extract '{}'; nothing to purge (see `a2h extracts`)".format(name))
        cursor = ext.apply_cursor
    finally:
        reg.close()
    trail = Trail(_trail_dir(cfg, name), rotate_mb=cfg.cdc.trail_rotate_mb)
    # Same exclusive lock as the replicat run: purging shifts global line
    # indices, which must never happen under a running replicat's feet.
    with trail.exclusive("--purge-applied"):
        deleted = trail.purge_applied(cursor)
    return {"name": name, "cursor": cursor, "purged_segments": len(deleted),
            "purged_paths": deleted}


def extract_lag(cfg, ext: Extract) -> Optional[Dict[str, object]]:
    """Best-effort replication lag for *ext* (tier-2 H3), or ``None`` if the
    source is unreachable / the probe is not permitted.

    * PostgreSQL — the slot's ``confirmed_flush_lsn`` vs ``pg_current_wal_lsn()``
      (``bytes_behind`` = WAL the slot still pins).
    * MySQL — the extract's persisted binlog coordinate vs the server's head
      (``SHOW BINARY LOG STATUS``).
    * Oracle — the capture watermark SCN vs the current SCN.
    """
    from ..config.store import build_source_adapter
    from ..constants import SourceDialect

    dialect = cfg.source.dialect
    try:
        if dialect is SourceDialect.POSTGRESQL:
            adapter = build_source_adapter(cfg)
            adapter.connect()
            try:
                from .sources.postgres_logical import PostgresLogicalSource

                pg_src = PostgresLogicalSource(adapter, ext.schema, [], ext.name)
                if ext.slot_name and hasattr(pg_src, "set_runtime_state"):
                    pg_src.set_runtime_state(slot=ext.slot_name)
                lag = pg_src.lag()
                if lag is not None:
                    lag["mode"] = "logical"
                return lag
            finally:
                adapter.close()
        if dialect is SourceDialect.MYSQL:
            from .sources.mysql_binlog import MySqlBinlogSource

            try:
                trailed = read_pos(_binlog_pos_file(cfg, ext.name))
            except Exception:  # noqa: BLE001 - a missing/corrupt pos file just means "unknown"
                trailed = None
            current = MySqlBinlogSource(cfg.source.to_dsn(), ext.schema, []).master_position()
            files_behind, bytes_behind = _mysql_binlog_behind(current, trailed)
            return {"mode": "binlog", "trailed_pos": trailed or None,
                    "current_pos": current or None,
                    "files_behind": files_behind, "bytes_behind": bytes_behind}
        if dialect is SourceDialect.SQLITE:
            from .sources.sqlite_snapshot import SqliteSnapshotSource

            adapter = build_source_adapter(cfg)
            adapter.connect()
            try:
                schema_ir = adapter.introspect_schema(ext.schema)
                pinned = set(ext.tables) if ext.tables else None
                tables = [
                    t for t in schema_ir.tables if pinned is None or t.name in pinned
                ]
                return SqliteSnapshotSource(
                    adapter, ext.schema, tables, _sqlite_state_file(cfg, ext.name)
                ).lag()
            finally:
                adapter.close()
        if dialect is SourceDialect.MSSQL:
            from .sources.mssql_cdc import MssqlCdcSource

            try:
                trailed = read_pos(_mssql_lsn_pos_file(cfg, ext.name))
            except Exception:  # noqa: BLE001
                trailed = None
            adapter = build_source_adapter(cfg)
            adapter.connect()
            try:
                return MssqlCdcSource(adapter, ext.schema, []).lag(trailed)
            finally:
                adapter.close()
        if dialect is SourceDialect.ORACLE:
            adapter = build_source_adapter(cfg)
            adapter.connect()
            try:
                # current_scn lives on the Oracle adapter only (not the ABC).
                current_scn = int(getattr(adapter, "current_scn", lambda: 0)())
                behind = (current_scn - ext.watermark) if current_scn else None
                cdc_mode = (getattr(getattr(cfg, "cdc", None), "mode", "auto") or "auto").strip().lower()
                lag_mode = "logminer" if cdc_mode == "logminer" else "scn"
                return {"mode": lag_mode, "watermark_scn": ext.watermark,
                        "current_scn": current_scn, "scn_behind": behind}
            finally:
                adapter.close()
    except Exception:  # noqa: BLE001 - lag is advisory; never fail the listing
        return None
    return None

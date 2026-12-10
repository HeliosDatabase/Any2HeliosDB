"""SQLite snapshot-diff CDC capture source.

Compares current primary-keyed rows from a SQLite database against a durable
per-extract hash state file (`sqlite_state.json`), emitting FK-ordered INSERT
(``I``), UPDATE (``U``), and child-first DELETE (``D``) change records with
monotonic ``[watermark, seq]`` positions and per-cycle transaction boundaries.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

from ...core.catalog_model import Table, order_tables_by_fk
from ...core.change_record import DELETE, INSERT, UPDATE, ChangeRecord, _decode, _encode


def _pk_token(pk_cols: Sequence[str], key: Dict[str, object]) -> str:
    payload = [_encode(key.get(c)) for c in pk_cols]
    return json.dumps(payload, separators=(",", ":"), sort_keys=False)


def _row_hash(cols: Sequence[str], after: Dict[str, object]) -> str:
    payload = [_encode(after.get(c)) for c in cols]
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _fsync_dir(directory: str) -> None:
    if not directory or not hasattr(os, "O_RDONLY"):
        return
    try:
        dfd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(dfd)
    except OSError:
        pass
    finally:
        os.close(dfd)


class SqliteSnapshotSource:
    """Deterministic snapshot-diff CDC source for local SQLite databases."""

    def __init__(
        self,
        adapter: Any,
        schema: str,
        tables: Sequence[Table],
        state_path: str,
    ) -> None:
        self.adapter = adapter
        self.schema = schema
        self.tables = list(tables)
        self.state_path = state_path
        self._pending_state: Optional[Dict[str, Any]] = None

    def _load_state(self) -> Optional[Dict[str, Any]]:
        if not os.path.exists(self.state_path):
            return None
        with open(self.state_path, "r") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return None
        return data

    def _scan_tables(
        self, pk_tables: Sequence[Table]
    ) -> Tuple[Dict[str, Dict[str, Dict[str, Any]]], Dict[str, Dict[str, Tuple[Dict[str, object], Dict[str, object]]]]]:
        state_tables: Dict[str, Dict[str, Dict[str, Any]]] = {}
        row_images: Dict[str, Dict[str, Tuple[Dict[str, object], Dict[str, object]]]] = {}
        for t in pk_tables:
            assert t.primary_key is not None
            pk_cols = list(t.primary_key.columns)
            cols = [c.name for c in t.columns]
            t_state: Dict[str, Dict[str, Any]] = {}
            t_rows: Dict[str, Tuple[Dict[str, object], Dict[str, object]]] = {}
            for row in self.adapter.stream_rows(t, cols):
                after = {col: row[i] for i, col in enumerate(cols)}
                key = {pk: after[pk] for pk in pk_cols}
                tok = _pk_token(pk_cols, key)
                t_state[tok] = {
                    "hash": _row_hash(cols, after),
                    "key": {pk: _encode(key[pk]) for pk in pk_cols},
                }
                t_rows[tok] = (key, after)
            state_tables[t.name] = t_state
            row_images[t.name] = t_rows
        return state_tables, row_images

    def capture(self, since_watermark: int) -> Tuple[List[ChangeRecord], int, List[str]]:
        """Capture inserts, updates, and deletes since the durable state file."""
        ordered = order_tables_by_fk(self.tables)
        pk_tables: List[Table] = []
        skipped: List[str] = []
        for t in ordered:
            if t.primary_key and t.primary_key.columns:
                pk_tables.append(t)
            else:
                skipped.append(t.name)

        prior = self._load_state()
        prior_tables = prior.get("tables", {}) if prior else {}
        new_watermark = int(since_watermark) + 1
        txn_id = new_watermark
        commit_ts = _dt.datetime.now(_dt.timezone.utc).isoformat()

        cur_state_tables, cur_rows = self._scan_tables(pk_tables)
        records: List[ChangeRecord] = []

        if prior is None:
            # Initial cycle: full snapshot in parent-before-child FK order.
            for t in pk_tables:
                for _tok, (key, after) in cur_rows.get(t.name, {}).items():
                    records.append(
                        ChangeRecord(
                            op=INSERT,
                            schema=self.schema,
                            table=t.name,
                            key=key,
                            after=after,
                            scn=new_watermark,
                            commit_ts=commit_ts,
                        )
                    )
        else:
            # 1) Deletes first, in reverse FK order (child rows before parents).
            for t in reversed(pk_tables):
                prev_t = prior_tables.get(t.name, {})
                cur_t = cur_state_tables.get(t.name, {})
                for tok, meta in prev_t.items():
                    if tok not in cur_t:
                        raw_key = meta.get("key", {})
                        key = {k: _decode(v) for k, v in raw_key.items()}
                        records.append(
                            ChangeRecord(
                                op=DELETE,
                                schema=self.schema,
                                table=t.name,
                                key=key,
                                after={},
                                scn=new_watermark,
                                commit_ts=commit_ts,
                            )
                        )
            # 2) Inserts and updates in forward FK order (parents before children).
            for t in pk_tables:
                prev_t = prior_tables.get(t.name, {})
                cur_t = cur_state_tables.get(t.name, {})
                cur_t_rows = cur_rows.get(t.name, {})
                for tok, (key, after) in cur_t_rows.items():
                    if tok not in prev_t:
                        records.append(
                            ChangeRecord(
                                op=INSERT,
                                schema=self.schema,
                                table=t.name,
                                key=key,
                                after=after,
                                scn=new_watermark,
                                commit_ts=commit_ts,
                            )
                        )
                    elif cur_t[tok]["hash"] != prev_t[tok].get("hash"):
                        records.append(
                            ChangeRecord(
                                op=UPDATE,
                                schema=self.schema,
                                table=t.name,
                                key=key,
                                after=after,
                                scn=new_watermark,
                                commit_ts=commit_ts,
                            )
                        )

        for seq, rec in enumerate(records):
            rec.source_pos = [new_watermark, seq]
            rec.txn_id = txn_id
        if records:
            records[-1].txn_end = True

        self._pending_state = {
            "watermark": new_watermark,
            "tables": cur_state_tables,
        }
        return records, new_watermark, skipped

    def adopt_tables_into_state(self, tables: Sequence[Table]) -> None:
        """Fold newly snapshot-adopted tables into pending state before commit."""
        if self._pending_state is None:
            prior = self._load_state() or {"watermark": 0, "tables": {}}
            self._pending_state = prior
        pk_new = [t for t in tables if t.primary_key and t.primary_key.columns]
        if not pk_new:
            return
        added_state, _ = self._scan_tables(pk_new)
        self._pending_state.setdefault("tables", {}).update(added_state)

    def save_state(self) -> None:
        """Persist captured SQLite key/hash snapshot atomically after trail append."""
        if self._pending_state is None:
            return
        parent = os.path.dirname(self.state_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        tmp = "{}.tmp.{}".format(self.state_path, os.getpid())
        with open(tmp, "w") as f:
            json.dump(self._pending_state, f, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.state_path)
        _fsync_dir(parent)

    def lag(self) -> Dict[str, object]:
        """Compute pending diff count against the persisted SQLite state without mutating it."""
        prior = self._load_state()
        prior_tables = prior.get("tables", {}) if prior else {}
        pk_tables = [t for t in self.tables if t.primary_key and t.primary_key.columns]
        cur_state_tables, _ = self._scan_tables(pk_tables)
        pending = 0
        for t in pk_tables:
            prev_t = prior_tables.get(t.name, {})
            cur_t = cur_state_tables.get(t.name, {})
            if prior is None:
                pending += len(cur_t)
                continue
            for tok in prev_t:
                if tok not in cur_t:
                    pending += 1
            for tok, meta in cur_t.items():
                if tok not in prev_t or meta["hash"] != prev_t[tok].get("hash"):
                    pending += 1
        return {
            "mode": "sqlite_diff",
            "pending_changes": pending,
            "bytes_behind": pending,
        }

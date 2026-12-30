"""Referentially-intact subsetting and PII-masked database cloning (``a2h clone``).

Combines multi-dialect source readers with deterministic PII masking and FK-aware
parent-before-child subsetting so teams can produce compact, developer-safe
``.nano`` capsules or test databases with zero dangling foreign keys.
"""
from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Set, Tuple

from .constants import Edition
from .core.catalog_model import DataTypeKind, Schema, order_tables_by_fk
from .core.orchestrator import MigrateStats, assert_distinct_source_and_target
from .errors import ConfigError

if TYPE_CHECKING:  # pragma: no cover - typing only
    from .config.model import ProjectConfig

VALID_MASK_STRATEGIES = frozenset({
    "null",
    "redact",
    "sha256",
    "email",
    "name",
    "random_int",
})


def _digest(seed: str, val: object) -> str:
    return hashlib.sha256("{}:{}".format(seed, val).encode("utf-8")).hexdigest()


def mask_value(
    val: object,
    strategy: str,
    seed: str = "a2h-clone",
    *,
    max_len: Optional[int] = None,
) -> object:
    """Deterministically mask a non-NULL cell value according to *strategy*."""
    if val is None:
        return None
    strat = (strategy or "").strip().lower()
    if strat not in VALID_MASK_STRATEGIES:
        raise ConfigError(
            "unknown mask strategy {!r} (valid: {})".format(
                strategy, ", ".join(sorted(VALID_MASK_STRATEGIES))
            )
        )
    if strat == "null":
        return None
    if strat == "redact":
        out = "[REDACTED]"
        if max_len and max_len > 0 and len(out) > max_len:
            return out[:max_len]
        if isinstance(val, (bytes, bytearray, memoryview)):
            return out.encode("ascii")
        return out
    h = _digest(seed, val)
    if strat == "sha256":
        return h[:max_len] if (max_len and max_len > 0) else h
    if strat == "email":
        em = "user_{}@example.invalid".format(h[:12])
        return em[:max_len] if (max_len and max_len > 0 and len(em) > max_len) else em
    if strat == "name":
        nm = "User {}".format(h[:8])
        return nm[:max_len] if (max_len and max_len > 0 and len(nm) > max_len) else nm
    return int(h[:12], 16) % 1_000_000


def _sample_keeps_row(
    row: Sequence[object],
    pk_idx: Sequence[int],
    sample_pct: float,
    seed: str,
    row_num: int,
) -> bool:
    if sample_pct >= 100.0:
        return True
    if sample_pct <= 0.0:
        return False
    if pk_idx:
        key_repr = "|".join(str(row[i]) for i in pk_idx)
    else:
        key_repr = str(row_num)
    bucket = int(_digest(seed, key_repr)[:8], 16) % 10_000
    return bucket < int(round(sample_pct * 100.0))


def _resolve_masks(cfg: "ProjectConfig", extra_masks: Optional[Dict[str, str]]) -> Dict[str, str]:
    merged: Dict[str, str] = {}
    for src_dict in (getattr(cfg, "mask", None) or {}, extra_masks or {}):
        for k, v in src_dict.items():
            strat = (v or "").strip().lower()
            if strat not in VALID_MASK_STRATEGIES:
                raise ConfigError(
                    "unknown mask strategy {!r} for {!r}".format(v, k)
                )
            merged[k.strip().lower()] = strat
    return merged


def run_clone(
    cfg: "ProjectConfig",
    *,
    where_filters: Optional[Dict[str, str]] = None,
    limit: Optional[int] = None,
    sample_pct: Optional[float] = None,
    masks: Optional[Dict[str, str]] = None,
    seed: str = "a2h-clone",
) -> MigrateStats:
    """Create a referentially-intact, PII-masked subset in ``cfg.target``.

    Tables load parent-before-child. Each parent records loaded primary/referenced
    key tuples, and child tables automatically filter out orphan rows whose
    parent key was excluded by *where_filters*, *sample_pct*, or *limit*.
    """
    from .config.store import (
        build_source_adapter,
        build_target_driver,
        build_type_registry,
        connect_both,
    )
    from .core.orchestrator import _order_views, _portable_view
    from .emit import ddl, mysql_ddl, oracle_ddl
    from .target.mysql_driver import mysql_ident
    from .target.psycopg_driver import quote_table

    resolved_masks = _resolve_masks(cfg, masks)
    filters_low = {(k or "").strip().lower(): v for k, v in (where_filters or {}).items() if v}

    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        assert_distinct_source_and_target(src, tgt, source_schema=cfg.source.schema)
        schema: Schema = src.introspect_schema(cfg.source.schema)
        if tgt.capabilities.edition == Edition.UNKNOWN:
            tgt.probe_capabilities()
        caps = tgt.capabilities
        dialect = getattr(tgt, "dialect", "postgres")
        is_oracle = dialect == "oracle"
        is_mysql = dialect == "mysql"
        pc = cfg.options.preserve_case or is_oracle
        reg = build_type_registry(cfg)
        stats = MigrateStats()
        stats.excluded_internal_tables = list(getattr(schema, "excluded_internal_tables", ()) or ())
        use_copy = bool(cfg.options.prefer_copy and caps.copy_from_stdin)
        stats.load_mode = "copy" if use_copy else "insert"

        def tname(name: str) -> str:
            return name if pc else name.lower()

        def qtable(name: str) -> str:
            if dialect == "oracle":
                return ".".join(oracle_ddl.oracle_ident(p) for p in name.split("."))
            if dialect == "mysql":
                return ".".join(mysql_ident(p) for p in name.split("."))
            return quote_table(name)

        from .errors import Any2HeliosError
        from .target.base import is_nano_internal_table

        if caps.edition is Edition.NANO:
            tgt_schema = getattr(getattr(tgt, "dsn", None), "schema", None)
            protected = [
                t.name for t in schema.tables
                if is_nano_internal_table(tname(t.name))
                or is_nano_internal_table(tname(t.name), tgt_schema)
            ]
            if protected:
                raise Any2HeliosError(
                    "refusing to drop or overwrite HeliosDB-Nano internal table(s) on target: {}".format(
                        ", ".join(protected)
                    )
                )

        ordered = order_tables_by_fk(schema.tables)

        # Track every parent key tuple column-set that any child FK references.
        needed_parent_keys: Dict[str, Set[Tuple[str, ...]]] = {}
        for child in ordered:
            for fk in child.foreign_keys:
                ref_low = fk.references_table.split(".")[-1].lower()
                ref_cols = tuple(c.lower() for c in fk.references_columns)
                if ref_cols:
                    needed_parent_keys.setdefault(ref_low, set()).add(ref_cols)

        if cfg.options.drop_existing:
            for t in reversed(ordered):
                if caps.edition is Edition.NANO and is_nano_internal_table(tname(t.name)):
                    continue
                cascade = "" if is_mysql else " CASCADE"
                tgt.execute("DROP TABLE IF EXISTS {}{}".format(qtable(tname(t.name)), cascade))
            if not is_mysql:
                for seq in schema.sequences:
                    try:
                        tgt.execute("DROP SEQUENCE IF EXISTS {}".format(qtable(tname(seq.name))))
                    except Exception:  # noqa: BLE001
                        break

        for seq in schema.sequences:
            stmt = None if is_mysql else (
                oracle_ddl.render_sequence_oracle(seq)
                if is_oracle
                else ddl.render_sequence(seq, pc)
            )
            if stmt:
                try:
                    tgt.execute(stmt)
                except Exception as exc:  # noqa: BLE001
                    stats.warnings.append("sequence {}: {}".format(seq.name, exc))

        for t in ordered:
            if is_oracle:
                ddl_stmt = oracle_ddl.render_create_table_oracle(t)
            elif is_mysql:
                ddl_stmt = mysql_ddl.render_create_table(t, reg, pc)
            else:
                ddl_stmt = ddl.render_create_table(
                    t,
                    reg,
                    pc,
                    prefer_uuidv7=bool(caps.uuidv7 and not caps.gen_random_uuid),
                )
            tgt.execute(ddl_stmt)
            stats.tables += 1

        # Store valid key tuples loaded into each parent table:
        # loaded_keys[parent_low][ref_cols_tuple] = set of row key tuples
        loaded_keys: Dict[str, Dict[Tuple[str, ...], Set[Tuple[Any, ...]]]] = {}

        for t in ordered:
            t_low = t.name.lower()
            cols = [c.name for c in t.columns]
            col_pos = {c.name.lower(): idx for idx, c in enumerate(t.columns)}
            tgt_cols = [tname(c) for c in cols]
            pk_idx = [col_pos[c.lower()] for c in (t.primary_key.columns if t.primary_key else []) if c.lower() in col_pos]

            fk_checks: List[Tuple[List[int], Set[Tuple[Any, ...]]]] = []
            for fk in t.foreign_keys:
                ref_low = fk.references_table.split(".")[-1].lower()
                ref_cols = tuple(c.lower() for c in fk.references_columns)
                if ref_low == t_low:
                    continue  # self-FK allowed across loaded subset or deferred
                parent_pool = loaded_keys.get(ref_low, {}).get(ref_cols)
                if parent_pool is not None:
                    f_idxs = [col_pos[c.lower()] for c in fk.columns if c.lower() in col_pos]
                    if len(f_idxs) == len(ref_cols):
                        fk_checks.append((f_idxs, parent_pool))

            col_masks: List[Tuple[int, str, Optional[int]]] = []
            for idx, col in enumerate(t.columns):
                m_key = "{}.{}".format(t_low, col.name.lower())
                if m_key in resolved_masks:
                    col_masks.append((idx, resolved_masks[m_key], col.data_type.length))

            record_key_sets = [
                (ref_cols, [col_pos[c] for c in ref_cols if c in col_pos])
                for ref_cols in needed_parent_keys.get(t_low, set())
            ]
            parent_store = loaded_keys.setdefault(t_low, {})
            for ref_cols, _ in record_key_sets:
                parent_store[ref_cols] = set()

            where = filters_low.get(t_low) or filters_low.get(t.fqn.lower())
            kept_rows: List[Tuple[Any, ...]] = []
            for r_i, raw in enumerate(
                src.stream_rows(t, cols, where=where, arraysize=cfg.options.batch_size)
            ):
                if sample_pct is not None and not _sample_keeps_row(raw, pk_idx, sample_pct, seed, r_i):
                    continue
                if fk_checks:
                    ok = True
                    for f_idxs, pool in fk_checks:
                        vals = tuple(raw[i] for i in f_idxs)
                        if all(v is None for v in vals):
                            continue
                        if vals not in pool:
                            ok = False
                            break
                    if not ok:
                        continue
                for ref_cols, idxs in record_key_sets:
                    if len(idxs) == len(ref_cols):
                        parent_store[ref_cols].add(tuple(raw[i] for i in idxs))
                if col_masks:
                    mut = list(raw)
                    for idx, strat, max_len in col_masks:
                        mut[idx] = mask_value(mut[idx], strat, seed=seed, max_len=max_len)
                    kept_rows.append(tuple(mut))
                else:
                    kept_rows.append(tuple(raw))
                if limit is not None and limit > 0 and len(kept_rows) >= limit:
                    break

            if use_copy:
                n = tgt.copy_rows(tname(t.name), tgt_cols, kept_rows)
            else:
                n = tgt.insert_rows(tname(t.name), tgt_cols, kept_rows)
            stats.rows[t.name] = n

        for t in ordered:
            for fk_stmt in (
                oracle_ddl.render_foreign_keys_oracle(t)
                if is_oracle
                else mysql_ddl.render_foreign_keys(t, pc)
                if is_mysql
                else ddl.render_foreign_keys(t, pc)
            ):
                try:
                    tgt.execute(fk_stmt)
                except Exception as exc:  # noqa: BLE001
                    stats.warnings.append("fk on {}: {}".format(t.name, exc))

        bool_cols = {
            c.name for t in ordered for c in t.columns if c.data_type.kind is DataTypeKind.BOOLEAN
        }
        for v in _order_views(schema.views):
            try:
                pv, notes = _portable_view(v, dialect, tgt.capabilities, bool_cols)
                for note in notes:
                    stats.warnings.append("view {}: {}".format(v.name, note))
                tgt.execute(ddl.render_view(pv, pc))
            except Exception as exc:  # noqa: BLE001
                stats.warnings.append("view {}: {}".format(v.name, exc))

        return stats
    finally:
        src.close()
        tgt.close()

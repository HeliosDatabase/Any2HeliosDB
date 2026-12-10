"""HeliosProxy v3.3.2 sharding topology advisor & ``proxy.toml`` generator."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from ..core.catalog_model import DataTypeKind, Schema, Table

_TOTAL_HASH_SLOTS = 16_384
_LOOKUP_NAME_HINTS = (
    "currenc",
    "countr",
    "region",
    "state",
    "status",
    "lookup",
    "config",
    "setting",
    "plan",
    "role",
    "permission",
    "category",
    "catalog",
    "tier",
    "code",
)
_PREFERRED_TENANT_KEYS = (
    "tenant_id",
    "org_id",
    "organization_id",
    "account_id",
    "workspace_id",
    "customer_id",
    "user_id",
)


@dataclass
class ShardNodeSpec:
    """Single primary shard definition emitted into ``proxy.toml``."""

    id: str
    host: str
    port: int
    slot_start: int
    slot_end: int

    @property
    def primary(self) -> str:
        return "{}:{}".format(self.host, self.port)


@dataclass
class ShardedTableSpec:
    """Table placement entry for ``[[sharding.tables]]``."""

    name: str
    table_class: str  # "sharded" | "reference" | "local"
    colocation_group: Optional[str] = None
    key_columns: List[Dict[str, str]] = field(default_factory=list)
    columns: List[str] = field(default_factory=list)
    reason: str = ""


@dataclass
class ShardingPlan:
    """Complete HeliosProxy ``[sharding]`` plan derived from a source :class:`Schema`."""

    listen_address: str
    admin_address: str
    default_function: str = "hdb_slot_v1"
    keyless_write: str = "refuse"
    shards: List[ShardNodeSpec] = field(default_factory=list)
    tables: List[ShardedTableSpec] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "listen_address": self.listen_address,
            "admin_address": self.admin_address,
            "default_function": self.default_function,
            "keyless_write": self.keyless_write,
            "shards": [
                {
                    "id": s.id,
                    "primary": s.primary,
                    "slot_ranges": [[s.slot_start, s.slot_end]],
                }
                for s in self.shards
            ],
            "tables": [asdict(t) for t in self.tables],
            "warnings": list(self.warnings),
        }


def _parse_nodes(nodes: Optional[Sequence[str]], shards: int) -> List[ShardNodeSpec]:
    specs: List[Tuple[str, str, int]] = []
    if nodes:
        for idx, raw in enumerate(nodes):
            item = raw.strip()
            if not item:
                continue
            sid = "s{}".format(idx)
            if "=" in item:
                sid, item = (p.strip() for p in item.split("=", 1))
            if ":" in item:
                host, port_s = item.rsplit(":", 1)
                port = int(port_s)
            else:
                host, port = item, 5432
            specs.append((sid, host, port))
    if not specs:
        n = max(1, int(shards))
        for idx in range(n):
            specs.append(("s{}".format(idx), "127.0.0.1", 5433 + idx))

    n = len(specs)
    base, rem = divmod(_TOTAL_HASH_SLOTS, n)
    out: List[ShardNodeSpec] = []
    cursor = 0
    for idx, (sid, host, port) in enumerate(specs):
        span = base + (1 if idx < rem else 0)
        lo = cursor
        hi = cursor + span - 1
        cursor = hi + 1
        out.append(ShardNodeSpec(id=sid, host=host, port=port, slot_start=lo, slot_end=hi))
    return out


def _key_family(table: Table, col_name: str) -> str:
    low = col_name.lower()
    for col in table.columns:
        if col.name.lower() == low:
            k = col.data_type.kind
            if k in (
                DataTypeKind.SMALLINT,
                DataTypeKind.INTEGER,
                DataTypeKind.BIGINT,
                DataTypeKind.SERIAL,
                DataTypeKind.BIGSERIAL,
            ):
                return "integer"
            if k is DataTypeKind.UUID:
                return "uuid"
            if k in (DataTypeKind.CHAR, DataTypeKind.VARCHAR, DataTypeKind.TEXT):
                return "text"
            return "auto"
    return "auto"


def _col_names(table: Table, preserve_case: bool) -> List[str]:
    return [c.name if preserve_case else c.name.lower() for c in table.columns]


def _pick_preferred_col(table: Table, preserve_case: bool) -> Optional[str]:
    by_low = {c.name.lower(): (c.name if preserve_case else c.name.lower()) for c in table.columns}
    for cand in _PREFERRED_TENANT_KEYS:
        if cand in by_low:
            return by_low[cand]
    return None


def recommend_sharding(
    schema: Schema,
    *,
    nodes: Optional[Sequence[str]] = None,
    shards: int = 2,
    reference_max_rows: int = 1000,
    row_counts: Optional[Dict[str, int]] = None,
    listen_address: str = "0.0.0.0:5432",
    admin_address: str = "127.0.0.1:9090",
    preserve_case: bool = False,
) -> ShardingPlan:
    """Analyze foreign keys, tenant keys, and table sizes to build a sharding plan."""
    shard_nodes = _parse_nodes(nodes, shards)
    plan = ShardingPlan(
        listen_address=listen_address,
        admin_address=admin_address,
        shards=shard_nodes,
    )
    by_low = {t.name.lower(): t for t in schema.tables}
    counts_low = {(k or "").lower(): int(v) for k, v in (row_counts or {}).items()}

    # Count inbound FK references and discover root parent chains.
    referenced_by_count: Dict[str, int] = {}
    for t in schema.tables:
        for fk in t.foreign_keys:
            ref = fk.references_table.split(".")[-1].lower()
            referenced_by_count[ref] = referenced_by_count.get(ref, 0) + 1

    def _root_ancestor_info(t: Table) -> Tuple[Optional[str], Optional[str]]:
        """Walk single-column tenant/entity FK chains to find (col_on_t, colocation_root)."""
        pref = _pick_preferred_col(t, preserve_case)
        if pref is not None:
            for fk in t.foreign_keys:
                if len(fk.columns) == 1 and fk.columns[0].lower() == pref.lower():
                    ref_tbl = fk.references_table.split(".")[-1].lower()
                    return pref, ref_tbl
            return pref, t.target_name(preserve_case)
        for fk in t.foreign_keys:
            if not fk.columns:
                continue
            ref_tbl = fk.references_table.split(".")[-1].lower()
            parent = by_low.get(ref_tbl)
            if parent is not None and (
                _pick_preferred_col(parent, preserve_case) is not None
                or referenced_by_count.get(ref_tbl, 0) == 1
            ):
                col = fk.columns[0]
                return (col if preserve_case else col.lower()), ref_tbl
        return None, None

    for t in schema.tables:
        tname = t.target_name(preserve_case)
        cols = _col_names(t, preserve_case)
        low = t.name.lower()
        row_cnt = counts_low.get(low)
        pref_col, coloc_root = _root_ancestor_info(t)

        # Lookup / small dimension table with no tenant key and no outgoing FKs to a sharded entity.
        is_small_known = row_cnt is not None and row_cnt <= reference_max_rows
        lookup_named = any(hint in low for hint in _LOOKUP_NAME_HINTS)
        ref_cnt = referenced_by_count.get(low, 0)
        looks_lookup = (
            not t.foreign_keys
            and pref_col is None
            and (
                is_small_known
                or (row_cnt is None and (ref_cnt >= 2 or (ref_cnt == 1 and lookup_named) or lookup_named))
            )
        )
        if looks_lookup:
            reason = (
                "small lookup table ({} <= {} rows)".format(row_cnt, reference_max_rows)
                if is_small_known
                else "dimension table referenced by foreign keys without tenant key"
            )
            plan.tables.append(
                ShardedTableSpec(
                    name=tname,
                    table_class="reference",
                    columns=cols,
                    reason=reason,
                )
            )
            continue

        if pref_col is not None:
            grp = "{}_grp".format(coloc_root or tname)
            fam = _key_family(t, pref_col)
            plan.tables.append(
                ShardedTableSpec(
                    name=tname,
                    table_class="sharded",
                    colocation_group=grp,
                    key_columns=[{"name": pref_col, "family": fam}],
                    columns=cols,
                    reason="colocated tenant/entity key ({})".format(pref_col),
                )
            )
            continue

        if t.primary_key and t.primary_key.columns:
            pk0 = t.primary_key.columns[0]
            pk_col = pk0 if preserve_case else pk0.lower()
            fam = _key_family(t, pk_col)
            plan.tables.append(
                ShardedTableSpec(
                    name=tname,
                    table_class="sharded",
                    colocation_group="{}_grp".format(tname),
                    key_columns=[{"name": pk_col, "family": fam}],
                    columns=cols,
                    reason="leading primary key",
                )
            )
            continue

        plan.warnings.append(
            "table {} has no primary key or tenant column; classified as reference".format(tname)
        )
        plan.tables.append(
            ShardedTableSpec(
                name=tname,
                table_class="reference",
                columns=cols,
                reason="keyless table fallback",
            )
        )

    return plan


def sharding_section_dict(plan: ShardingPlan) -> Dict[str, Any]:
    """Return the ``[sharding]`` dict accepted by ``proxy.toml`` and ``/api/sharding/what_if``."""
    tables_cfg: List[Dict[str, Any]] = []
    for t in plan.tables:
        entry: Dict[str, Any] = {
            "name": t.name,
            "class": t.table_class,
        }
        if t.colocation_group:
            entry["colocation_group"] = t.colocation_group
        if t.columns:
            entry["columns"] = list(t.columns)
        if t.table_class == "sharded":
            entry["key_columns"] = [dict(k) for k in t.key_columns]
        else:
            entry["key_columns"] = []
        tables_cfg.append(entry)

    return {
        "enabled": True,
        "default_function": plan.default_function,
        "epoch_pinning": False,
        "keyless_write": plan.keyless_write,
        "max_merge_memory_bytes": 67_108_864,
        "max_scatter_wait_ms": 5000,
        "partial_results": "fail",
        "reference_broadcast_guc": True,
        "two_phase_commit": False,
        "shards": [
            {
                "id": s.id,
                "primary": s.primary,
                "authority_epoch": 1,
                "list_values": [],
                "replicas": [],
                "schemas": [],
                "tenants": [],
                "slot_ranges": [[s.slot_start, s.slot_end]],
            }
            for s in plan.shards
        ],
        "tables": tables_cfg,
    }


def render_proxy_toml(plan: ShardingPlan) -> str:
    """Serialize a validated HeliosProxy ``proxy.toml`` configuration."""
    import tomli_w

    doc: Dict[str, Any] = {
        "admin_address": plan.admin_address,
        "listen_address": plan.listen_address,
        "nodes": [
            {
                "name": s.id,
                "host": s.host,
                "port": s.port,
                "role": "primary",
            }
            for s in plan.shards
        ],
        "sharding": sharding_section_dict(plan),
    }
    return tomli_w.dumps(doc)

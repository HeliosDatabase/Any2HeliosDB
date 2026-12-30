"""Zero-downtime application cutover via HeliosProxy + Any2HeliosDB CDC/validation."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from ..errors import ConfigError
from .client import ProxyAdminClient

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import ProjectConfig


@dataclass
class CutoverReport:
    """Structured outcome of an orchestrated Proxy write-hold cutover."""

    ok: bool
    dry_run: bool = False
    mirror_mode: bool = False
    held_writes: bool = False
    released_writes: bool = False
    rolled_back: bool = False
    cdc_drained: Optional[Dict[str, Any]] = None
    counts_passed: bool = False
    data_passed: bool = False
    functional_passed: bool = True
    switchover_status: Dict[str, Any] = field(default_factory=dict)
    migration_status: Optional[Dict[str, Any]] = None
    errors: List[str] = field(default_factory=list)


def _check_parity(
    cfg: "ProjectConfig",
    sample_rows: int,
) -> tuple[bool, bool, bool, List[str]]:
    """Run TEST_COUNT, TEST_DATA (when sample_rows >= 0), and TEST_FUNCTIONAL parity gates."""
    from ..config.store import build_source_adapter, build_target_driver, connect_both
    from ..validate.counts import run_test_count
    from ..validate.data import run_test_data
    from ..validate.functional import run_test_functional
    from ..validate.util import effective_preserve_case

    errors: List[str] = []
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        schema = src.introspect_schema(cfg.source.schema)
        if not schema.tables:
            return False, False, False, [
                "source schema {!r} has 0 tables; refusing cutover".format(
                    cfg.source.schema or schema.name
                )
            ]
        pc = effective_preserve_case(cfg, tgt)
        count_res = run_test_count(src, tgt, schema.tables, pc)
        counts_ok = bool(count_res.passed)
        if not counts_ok:
            errors.extend(
                "TEST_COUNT {}: {}".format(e.table, e.message) for e in count_res.errors
            )

        data_ok = True
        if sample_rows >= 0:
            for tbl in schema.tables:
                res = run_test_data(
                    src,
                    tgt,
                    tbl,
                    sample_rows=sample_rows,
                    max_errors=cfg.options.test_data_max_errors,
                    batch_size=cfg.options.batch_size,
                    preserve_case=pc,
                )
                if not res.passed:
                    data_ok = False
                    errors.extend(
                        "TEST_DATA {}: {}".format(e.table, e.message) for e in res.errors
                    )

        func_res = run_test_functional(schema, tgt, pc)
        functional_ok = bool(func_res.passed)
        if not functional_ok:
            errors.extend(
                "TEST_FUNCTIONAL {}: {}".format(e.table, e.message) for e in func_res.errors
            )

        return counts_ok, data_ok, functional_ok, errors
    finally:
        src.close()
        tgt.close()


def _unpack_parity(parity: tuple) -> tuple[bool, bool, bool, List[str]]:
    """Accept both 4-tuple and legacy 3-tuple (test monkeypatch) parity returns."""
    if len(parity) == 3:
        counts_ok, data_ok, errs = parity
        return bool(counts_ok), bool(data_ok), True, list(errs)
    counts_ok, data_ok, functional_ok, errs = parity
    return bool(counts_ok), bool(data_ok), bool(functional_ok), list(errs)


def _extract_bytes_behind(lag: Optional[Dict[str, Any]]) -> Optional[int]:
    if not isinstance(lag, dict):
        return None
    for key in ("bytes_behind", "scn_behind"):
        val = lag.get(key)
        if isinstance(val, int):
            return val
    return None


def run_cutover(
    cfg: "ProjectConfig",
    extract_name: Optional[str] = None,
    sample_rows: int = 100,
    force: bool = False,
    dry_run: bool = False,
) -> CutoverReport:
    """Coordinate zero-downtime cutover behind HeliosProxy.

    Steps:
      1. Inspect Proxy switchover & optional migration-mirror status (+ CDC lag).
      2. If not *dry_run*, hold application writes via ``POST /api/switchover``.
      3. Drain final CDC delta (when *extract_name* is provided).
      4. Validate count + row-checksum parity against the live source and target.
      5. Flip Proxy cutover (if mirror active) + invalidate cache + release writes;
         on any parity failure or exception, roll back cutover and always release
         the write hold so production traffic is never left wedged.
    """
    admin_url = getattr(getattr(cfg, "proxy", None), "admin_url", None)
    if not admin_url:
        raise ConfigError("[proxy] admin_url is required for `a2h cutover`")

    client = ProxyAdminClient(admin_url, token=cfg.proxy.resolved_token())
    sw_status = client.get_switchover()
    mig_status = client.migration_status()
    mirror_mode = mig_status is not None
    report = CutoverReport(
        ok=False,
        dry_run=bool(dry_run),
        mirror_mode=mirror_mode,
        switchover_status=sw_status,
        migration_status=mig_status,
    )

    if extract_name and (cfg.proxy.max_lag_bytes > 0 or cfg.proxy.max_lag_seconds > 0) and not force:
        from ..cdc.engine import extract_lag, list_extracts

        matches = [e for e in list_extracts(cfg) if e.name == extract_name]
        if matches:
            lag = extract_lag(cfg, matches[0])
            behind = _extract_bytes_behind(lag)
            if (
                cfg.proxy.max_lag_bytes > 0
                and behind is not None
                and behind > cfg.proxy.max_lag_bytes
            ):
                report.errors.append(
                    "CDC extract {!r} lag ({}) exceeds [proxy] max_lag_bytes ({}); "
                    "wait for drain or pass --force".format(
                        extract_name, behind, cfg.proxy.max_lag_bytes
                    )
                )
                return report
            sec_behind = lag.get("seconds_behind") if isinstance(lag, dict) else None
            if (
                cfg.proxy.max_lag_seconds > 0
                and isinstance(sec_behind, (int, float))
                and sec_behind > cfg.proxy.max_lag_seconds
            ):
                report.errors.append(
                    "CDC extract {!r} lag ({}s) exceeds [proxy] max_lag_seconds ({}s); "
                    "wait for drain or pass --force".format(
                        extract_name, sec_behind, cfg.proxy.max_lag_seconds
                    )
                )
                return report

    if dry_run:
        counts_ok, data_ok, functional_ok, errs = _unpack_parity(_check_parity(cfg, sample_rows))
        report.counts_passed = counts_ok
        report.data_passed = data_ok
        report.functional_passed = functional_ok
        report.errors.extend(errs)
        report.ok = bool(counts_ok and data_ok and functional_ok)
        return report

    try:
        report.switchover_status = client.hold_writes()
        report.held_writes = True

        if extract_name:
            from ..cdc.engine import run_extract, run_replicat

            ext_res = run_extract(cfg, extract_name)
            rep_res = run_replicat(cfg, extract_name)
            report.cdc_drained = {"extract": ext_res, "replicat": rep_res}

        counts_ok, data_ok, functional_ok, errs = _unpack_parity(_check_parity(cfg, sample_rows))
        report.counts_passed = counts_ok
        report.data_passed = data_ok
        report.functional_passed = functional_ok
        report.errors.extend(errs)

        if not (counts_ok and data_ok and functional_ok) and not force:
            if mirror_mode:
                client.rollback_cutover()
                report.rolled_back = True
            return report

        if mirror_mode:
            report.migration_status = client.cutover(hold_ms=cfg.proxy.hold_ms, force=force)
        if cfg.proxy.invalidate_cache:
            client.invalidate_cache()
        report.switchover_status = client.release_writes()
        report.released_writes = True
        report.ok = True
        return report
    except Exception as exc:  # noqa: BLE001
        report.errors.append(str(exc))
        if mirror_mode and not report.rolled_back:
            try:
                client.rollback_cutover()
                report.rolled_back = True
            except Exception:  # noqa: BLE001
                pass
        return report
    finally:
        if report.held_writes and not report.released_writes:
            try:
                report.switchover_status = client.release_writes()
                report.released_writes = True
            except Exception as rel_exc:  # noqa: BLE001
                report.errors.append("failed to release switchover hold: {}".format(rel_exc))

"""Branch-sandboxed migration rehearsal (``a2h migrate --sandbox-branch``)."""
from __future__ import annotations

import re
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Iterator

from ..constants import TargetDriverKind
from ..errors import ConfigError
from ..proxy.client import ProxyAdminClient
from ..target.base import validate_branch_ident

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import ProjectConfig

_TTL_RE = re.compile(r"^\d+\s*(ms|s|m|h|d)$", re.IGNORECASE)


def validate_branch_ttl(ttl: str) -> str:
    cleaned = (ttl or "").strip()
    if not _TTL_RE.match(cleaned):
        raise ConfigError(
            "invalid branch TTL {!r} (expected e.g. '30m', '1h', '60s')".format(ttl)
        )
    return cleaned


@dataclass
class SandboxBranchInfo:
    branch: str
    mode: str  # "nano_sql" | "proxy_api"
    expires_in: str
    dropped: bool = False


def _use_proxy_branch_api(cfg: "ProjectConfig") -> bool:
    return bool(
        cfg.target.driver is TargetDriverKind.PSYCOPG
        and cfg.proxy.admin_url
        and cfg.proxy.sharded is not True
    )


def _existing_branch_label(tgt, branch: str) -> tuple[bool, str | None]:
    """Return ``(exists, label)`` for *branch* using ``SHOW DATABASE BRANCHES``.

    Returns ``(False, None)`` when the driver does not support ``query`` or the
    server rejects the listing statement.
    """
    if not hasattr(tgt, "query"):
        return False, None
    try:
        rows = tgt.query("SHOW DATABASE BRANCHES")
    except Exception:  # noqa: BLE001 - server may not expose branch listing
        return False, None
    target_low = branch.lower()
    for row in rows or ():
        if not row:
            continue
        name = str(row[0] or "").strip().lower()
        if name != target_low:
            continue
        # Label may appear in a subsequent column (dict-like or positional tuple).
        label = None
        if hasattr(row, "get"):
            label = row.get("label")
        elif len(row) >= 2:
            # Find an exact 'a2h_rehearsal' tag anywhere in the metadata columns
            # when column ordering varies across server versions.
            for cell in row[1:]:
                if cell is not None and str(cell).strip():
                    val = str(cell).strip()
                    if val == "a2h_rehearsal":
                        return True, val
                    if label is None:
                        label = val
        return True, (str(label).strip() if label is not None else None)
    return False, None


def _create_nano_sql_branch(
    cfg: "ProjectConfig",
    branch: str,
    ttl: str,
    *,
    ephemeral: bool = False,
    replace_branch: bool = False,
) -> None:
    from ..config.store import build_target_driver

    boot_cfg = replace(cfg, target=replace(cfg.target, branch=None))
    tgt = build_target_driver(boot_cfg)
    tgt.connect()
    try:
        exists, label = _existing_branch_label(tgt, branch)
        if exists and label != "a2h_rehearsal" and not replace_branch:
            raise ConfigError(
                "refusing to drop existing branch {!r} (label={!r}); "
                "use a different name or pass --replace-branch".format(branch, label)
            )
        if (not exists) or label == "a2h_rehearsal" or replace_branch:
            try:
                tgt.execute("DROP DATABASE BRANCH IF EXISTS {}".format(branch))
            except Exception:  # noqa: BLE001 - best effort pre-clean
                pass
        if ephemeral:
            try:
                tgt.execute("CREATE EPHEMERAL DATABASE BRANCH {} FROM main".format(branch))
                return
            except Exception:  # noqa: BLE001 - fall back to TTL branch on pre-5.2 Nano
                pass
        tgt.execute(
            "CREATE DATABASE BRANCH {} FROM main WITH (expires_in = '{}', label = 'a2h_rehearsal')"
            .format(branch, ttl)
        )
    finally:
        tgt.close()


def _drop_nano_sql_branch(cfg: "ProjectConfig", branch: str) -> bool:
    from ..config.store import build_target_driver

    boot_cfg = replace(cfg, target=replace(cfg.target, branch=None))
    tgt = build_target_driver(boot_cfg)
    tgt.connect()
    try:
        tgt.execute("DROP DATABASE BRANCH IF EXISTS {}".format(branch))
        return True
    except Exception:  # noqa: BLE001
        return False
    finally:
        tgt.close()


@contextmanager
def sandbox_branch_session(
    cfg: "ProjectConfig",
    branch_name: str,
    ttl: str = "1h",
    drop_branch: bool = False,
    ephemeral: bool = False,
    replace_branch: bool = False,
) -> Iterator[tuple["ProjectConfig", SandboxBranchInfo]]:
    """Create an isolated HeliosDB branch and yield a branch-bound :class:`ProjectConfig`.

    Uses Proxy ``/api/branch`` (targeting ``<dbname>@<branch>``) when Proxy admin
    is configured for non-sharded traffic, otherwise executes HeliosDB-Nano's
    ``CREATE DATABASE BRANCH ... WITH (expires_in = ...)`` + ``USE BRANCH``.
    """
    branch = validate_branch_ident(branch_name)
    if branch.strip().lower() == "main":
        raise ConfigError(
            "refusing to use 'main' as --sandbox-branch; specify an isolated rehearsal branch name"
        )
    valid_ttl = validate_branch_ttl(ttl)

    if _use_proxy_branch_api(cfg):
        assert cfg.proxy.admin_url is not None
        client = ProxyAdminClient(cfg.proxy.admin_url, token=cfg.proxy.resolved_token())
        try:
            client.create_branch(branch, base="main")
            base_db = (cfg.target.dbname or "postgres").split("@", 1)[0]
            branched_cfg = replace(
                cfg,
                target=replace(cfg.target, dbname="{}@{}".format(base_db, branch), branch=None),
            )
            info = SandboxBranchInfo(branch=branch, mode="proxy_api", expires_in=valid_ttl)
            failed = False
            try:
                yield branched_cfg, info
            except BaseException:
                failed = True
                raise
            finally:
                if drop_branch or failed:
                    try:
                        client.drop_branch(branch)
                        info.dropped = True
                    except Exception:  # noqa: BLE001
                        pass
            return
        except Exception as exc:  # noqa: BLE001
            raise ConfigError(
                "could not create sandbox branch {!r} via HeliosProxy {}: {}".format(
                    branch, cfg.proxy.admin_url, exc
                )
            ) from exc

    _create_nano_sql_branch(
        cfg, branch, valid_ttl, ephemeral=ephemeral, replace_branch=replace_branch
    )
    branched_cfg = replace(cfg, target=replace(cfg.target, branch=branch))
    info = SandboxBranchInfo(
        branch=branch,
        mode="nano_ephemeral" if ephemeral else "nano_sql",
        expires_in=valid_ttl,
    )
    failed = False
    try:
        yield branched_cfg, info
    except BaseException:
        failed = True
        raise
    finally:
        if drop_branch or failed:
            info.dropped = _drop_nano_sql_branch(cfg, branch)

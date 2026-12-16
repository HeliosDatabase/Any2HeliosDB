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


def _create_nano_sql_branch(
    cfg: "ProjectConfig", branch: str, ttl: str, *, ephemeral: bool = False
) -> None:
    from ..config.store import build_target_driver

    boot_cfg = replace(cfg, target=replace(cfg.target, branch=None))
    tgt = build_target_driver(boot_cfg)
    tgt.connect()
    try:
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
) -> Iterator[tuple["ProjectConfig", SandboxBranchInfo]]:
    """Create an isolated HeliosDB branch and yield a branch-bound :class:`ProjectConfig`.

    Uses Proxy ``/api/branch`` (targeting ``<dbname>@<branch>``) when Proxy admin
    is configured for non-sharded traffic, otherwise executes HeliosDB-Nano's
    ``CREATE DATABASE BRANCH ... WITH (expires_in = ...)`` + ``USE BRANCH``.
    """
    branch = validate_branch_ident(branch_name)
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

    _create_nano_sql_branch(cfg, branch, valid_ttl, ephemeral=ephemeral)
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

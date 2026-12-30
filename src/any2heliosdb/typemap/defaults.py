"""Default source→HeliosDB type mappings.

Seeded from the HeliosDB Rust migration toolkit
(``Full/tools/migration/src/schema/mapping.rs``) and hardened for real-world
catalog type strings (e.g. ``TIMESTAMP(6) WITH TIME ZONE``). Each mapper returns
a :class:`~any2heliosdb.core.catalog_model.DataType`. Unmapped types become
``DataType(CUSTOM, custom=<verbatim>)`` so the emitter can pass them through and
record a target-gap rather than guessing.
"""
from __future__ import annotations

import re
from typing import Optional, Tuple

from ..core.catalog_model import DataType, DataTypeKind as K

_PARAMS = re.compile(r"\(([^)]*)\)")


def _params(type_str: str) -> Optional[str]:
    m = _PARAMS.search(type_str)
    return m.group(1) if m else None


def _pscale(type_str: str, default_p: int = 38, default_s: int = 0) -> Tuple[int, int]:
    p = _params(type_str)
    if not p:
        return default_p, default_s
    parts = [x.strip() for x in p.split(",")]
    try:
        if len(parts) == 2:
            return int(parts[0]), int(parts[1])
        if len(parts) == 1 and parts[0]:
            return int(parts[0]), 0
    except ValueError:
        pass
    return default_p, default_s


def _len(type_str: str, default: int) -> int:
    p = _params(type_str)
    if not p:
        return default
    try:
        return int(p.split(",")[0].strip())
    except ValueError:
        return default


def map_oracle_type(src: str) -> DataType:
    u = src.upper().strip()
    if u.startswith("NUMBER") or u.startswith("DECIMAL"):
        if _params(u) is None:
            # Bare NUMBER (no precision/scale): Oracle allows any magnitude/scale,
            # so pinning DECIMAL(38,0) would silently truncate fractions (0.125 ->
            # 0). Emit unconstrained NUMERIC and let the emitter pick a
            # high-fidelity, non-truncating target type.
            return DataType(K.NUMERIC)
        p, s = _pscale(u)
        return DataType.decimal(p, s)
    if u.startswith("VARCHAR2") or u.startswith("NVARCHAR2") or u.startswith("VARCHAR"):
        return DataType.varchar(_len(u, 255))
    if u.startswith("NCHAR") or u.startswith("CHAR"):
        return DataType.char(_len(u, 1))
    if u.startswith("FLOAT"):
        # Bare Oracle FLOAT is FLOAT(126) -> exact NUMERIC; FLOAT(p<=53) -> 8-byte
        # DOUBLE PRECISION (A2H-47, A2H-84).
        if _params(u) is None:
            return DataType(K.NUMERIC)
        p, _s = _pscale(u, default_p=126, default_s=0)
        return DataType.of(K.DOUBLE_PRECISION) if p <= 53 else DataType(K.NUMERIC)
    if u == "BINARY_FLOAT":
        return DataType.of(K.REAL)
    if u == "BINARY_DOUBLE":
        return DataType.of(K.DOUBLE_PRECISION)
    if u in ("INTEGER", "INT"):
        return DataType.of(K.INTEGER)
    if u == "SMALLINT":
        return DataType.of(K.SMALLINT)
    if u in ("CLOB", "NCLOB", "LONG"):
        return DataType.of(K.TEXT)
    if u in ("BLOB", "RAW", "LONG RAW") or u.startswith("RAW"):
        return DataType.of(K.BYTEA)
    if u.startswith("INTERVAL"):
        return DataType.of(K.INTERVAL)
    if u.startswith("TIMESTAMP"):
        if "TIME ZONE" in u:  # WITH TIME ZONE or WITH LOCAL TIME ZONE
            return DataType.of(K.TIMESTAMPTZ)
        return DataType.of(K.TIMESTAMP)
    if u == "DATE":
        # Oracle DATE carries a time component → TIMESTAMP, per the toolkit.
        return DataType.of(K.TIMESTAMP)
    if u in ("ROWID", "UROWID", "XMLTYPE"):
        return DataType.of(K.TEXT)
    return DataType(K.CUSTOM, custom=src)


def map_mysql_type(src: str) -> DataType:
    u = src.upper().strip()
    is_unsigned = bool(re.search(r"\bUNSIGNED\b", u))
    base_u = re.sub(r"\b(?:UNSIGNED|ZEROFILL)\b", "", u).strip()
    base_u = re.sub(r"\s+", " ", base_u)
    if base_u == "TINYINT(1)" or base_u in ("BOOLEAN", "BOOL"):
        return DataType.of(K.BOOLEAN)
    if base_u == "BIT" or base_u.startswith("BIT("):
        width = _len(base_u, 1) if _params(base_u) is not None else 1
        if width == 1:
            return DataType.of(K.BOOLEAN)
        return DataType(K.CUSTOM, custom="BIT({})".format(width))
    if base_u.startswith("DECIMAL") or base_u.startswith("NUMERIC"):
        p, s = _pscale(base_u)
        return DataType.numeric(p, s)
    if base_u.startswith("VARCHAR"):
        return DataType.varchar(_len(base_u, 255))
    if base_u.startswith("CHAR"):
        return DataType.char(_len(base_u, 1))
    if base_u.startswith("TINYINT") or base_u == "YEAR":
        return DataType.of(K.SMALLINT)
    if base_u.startswith("SMALLINT"):
        return DataType.of(K.INTEGER if is_unsigned else K.SMALLINT)
    if base_u.startswith("MEDIUMINT") or base_u.startswith("INTEGER") or base_u.startswith("INT"):
        return DataType.of(K.BIGINT if is_unsigned else K.INTEGER)
    if base_u.startswith("BIGINT"):
        return DataType.numeric(20, 0) if is_unsigned else DataType.of(K.BIGINT)
    if base_u.startswith("FLOAT"):
        return DataType.of(K.REAL)
    if base_u.startswith("DOUBLE") or base_u == "REAL":
        return DataType.of(K.DOUBLE_PRECISION)
    if base_u in ("TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT"):
        return DataType.of(K.TEXT)
    if (
        base_u in ("BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB")
        or base_u.startswith("BINARY")
        or base_u.startswith("VARBINARY")
    ):
        return DataType.of(K.BYTEA)
    if base_u == "DATE":
        return DataType.of(K.DATE)
    if base_u == "TIME" or base_u.startswith("TIME("):
        return DataType.of(K.TIME)
    if base_u.startswith("DATETIME") or base_u.startswith("TIMESTAMP"):
        return DataType.of(K.TIMESTAMP)
    if base_u == "JSON":
        return DataType.of(K.JSONB)
    if base_u.startswith("ENUM") or base_u.startswith("SET"):
        return DataType.of(K.TEXT)
    return DataType(K.CUSTOM, custom=src)


def map_mssql_type(src: str) -> DataType:
    u = src.upper().strip()
    if u in ("VARCHAR(MAX)", "NVARCHAR(MAX)", "TEXT", "NTEXT"):
        return DataType.of(K.TEXT)
    if u.startswith("VARCHAR") or u.startswith("NVARCHAR"):
        return DataType.varchar(_len(u, 255))
    if u.startswith("NCHAR") or u.startswith("CHAR"):
        return DataType.char(_len(u, 1))
    if u.startswith("DECIMAL") or u.startswith("NUMERIC"):
        p, s = _pscale(u)
        return DataType.numeric(p, s)
    if u in ("MONEY", "SMALLMONEY"):
        return DataType.decimal(19, 4)
    if u == "TINYINT" or u == "SMALLINT":
        return DataType.of(K.SMALLINT)
    if u in ("INT", "INTEGER"):
        return DataType.of(K.INTEGER)
    if u == "BIGINT":
        return DataType.of(K.BIGINT)
    if u == "REAL":
        return DataType.of(K.REAL)
    if u == "FLOAT":
        return DataType.of(K.DOUBLE_PRECISION)
    if u in ("IMAGE", "ROWVERSION", "TIMESTAMP") or u.startswith("BINARY") or u.startswith("VARBINARY"):
        return DataType.of(K.BYTEA)
    if u == "DATE":
        return DataType.of(K.DATE)
    if u == "TIME" or u.startswith("TIME("):
        return DataType.of(K.TIME)
    if u.startswith("DATETIME2") or u in ("DATETIME", "SMALLDATETIME"):
        return DataType.of(K.TIMESTAMP)
    if u.startswith("DATETIMEOFFSET"):
        return DataType.of(K.TIMESTAMPTZ)
    if u == "BIT":
        return DataType.of(K.BOOLEAN)
    if u == "UNIQUEIDENTIFIER":
        return DataType.of(K.UUID)
    if u == "XML":
        return DataType.of(K.TEXT)
    return DataType(K.CUSTOM, custom=src)


def map_postgresql_type(src: str) -> DataType:
    raw_src = src.strip()
    if raw_src.endswith("[]"):
        return DataType.array_of(map_postgresql_type(raw_src[:-2].strip()))
    u = raw_src.upper()
    if u.startswith("VARCHAR") or u.startswith("CHARACTER VARYING"):
        if _params(u) is None:
            # Unbounded PostgreSQL varchar -> TEXT (DataType(VARCHAR) rendered as VARCHAR(255)).
            return DataType.of(K.TEXT)
        return DataType.varchar(_len(u, 255))
    if u.startswith("CHAR") or u.startswith("CHARACTER"):
        return DataType.char(_len(u, 1))
    if u.startswith("NUMERIC") or u.startswith("DECIMAL"):
        if _params(u) is None:
            # Bare NUMERIC (no precision/scale, e.g. an unconstrained PG column or
            # a HeliosDB numeric that exposes no size): leave precision/scale
            # unset so the emitter can choose a high-fidelity, non-truncating type
            # rather than the (38,0)-scale-0 default, which would drop the fraction.
            return DataType(K.NUMERIC)
        p, s = _pscale(u)
        return DataType.numeric(p, s)
    simple = {
        "SMALLINT": K.SMALLINT, "INT2": K.SMALLINT,
        "INTEGER": K.INTEGER, "INT": K.INTEGER, "INT4": K.INTEGER,
        "BIGINT": K.BIGINT, "INT8": K.BIGINT,
        "REAL": K.REAL, "FLOAT4": K.REAL,
        "DOUBLE PRECISION": K.DOUBLE_PRECISION, "FLOAT8": K.DOUBLE_PRECISION,
        "TEXT": K.TEXT, "BYTEA": K.BYTEA, "DATE": K.DATE,
        "BOOLEAN": K.BOOLEAN, "BOOL": K.BOOLEAN, "JSON": K.JSON, "JSONB": K.JSONB,
        "UUID": K.UUID, "INTERVAL": K.INTERVAL,
        "TIMESTAMP": K.TIMESTAMP, "TIMESTAMPTZ": K.TIMESTAMPTZ,
        "TIME": K.TIME,
    }
    if u in simple:
        return DataType.of(simple[u])
    if u.startswith("TIMESTAMP"):
        # "TIMESTAMP WITHOUT TIME ZONE" contains the substring "TIME ZONE" too, so
        # match the full "WITH TIME ZONE" (which is NOT a substring of "WITHOUT
        # TIME ZONE") to avoid promoting a naive timestamp to tz-aware.
        return DataType.of(K.TIMESTAMPTZ if "WITH TIME ZONE" in u else K.TIMESTAMP)
    # PostgreSQL information_schema reports enums/composites/domains as
    # USER-DEFINED and arrays as ARRAY; tsvector/xml/network/bit types have no
    # portable HeliosDB equivalent. Fall back to TEXT (values are preserved as
    # text) so a real-PostgreSQL source migrates instead of emitting an
    # unparseable type name like "USER-DEFINED". ENUM/array values round-trip
    # losslessly as text; refine with a DATA_TYPE override when a target type exists.
    if u in ("USER-DEFINED", "ARRAY", "TSVECTOR", "TSQUERY", "XML",
             "CIDR", "INET", "MACADDR", "MACADDR8", "BIT", "BIT VARYING", "MONEY"):
        return DataType.of(K.TEXT)
    return DataType(K.CUSTOM, custom=src)


def map_sqlite_type(src: str) -> DataType:
    """Map SQLite declared column types and type affinity to HeliosDB :class:`DataType`."""
    u = (src or "").upper().strip()
    if not u:
        return DataType.of(K.TEXT)
    if u in ("BOOLEAN", "BOOL", "TINYINT(1)"):
        return DataType.of(K.BOOLEAN)
    if u == "UUID":
        return DataType.of(K.UUID)
    if u == "JSONB":
        return DataType.of(K.JSONB)
    if u == "JSON":
        return DataType.of(K.JSON)
    if u.startswith(("TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE")):
        return DataType.of(K.TIMESTAMPTZ)
    if u.startswith(("DATETIME", "TIMESTAMP")):
        return DataType.of(K.TIMESTAMP)
    if u == "DATE":
        return DataType.of(K.DATE)
    if u == "TIME":
        return DataType.of(K.TIME)
    if u in ("BIGINT", "INT8"):
        return DataType.of(K.BIGINT)
    if u in ("SMALLINT", "INT2", "TINYINT"):
        return DataType.of(K.SMALLINT)
    if u in ("INTEGER", "INT", "INT4", "MEDIUMINT"):
        # SQLite integers can store 64-bit signed values regardless of declared width (A2H-06, A2H-84).
        return DataType.of(K.BIGINT)
    if u.startswith(("VARCHAR", "NVARCHAR", "CHARACTER VARYING")):
        return DataType.varchar(_len(u, 255)) if _params(u) is not None else DataType(K.VARCHAR)
    if u.startswith(("NCHAR", "CHAR", "CHARACTER")):
        return DataType.char(_len(u, 1))
    if u in ("TEXT", "CLOB"):
        return DataType.of(K.TEXT)
    if u in ("BLOB", "BYTEA", "BINARY") or u.startswith("VARBINARY"):
        return DataType.of(K.BYTEA)
    if u == "FLOAT4":
        return DataType.of(K.REAL)
    if u in ("REAL", "DOUBLE", "DOUBLE PRECISION", "FLOAT", "FLOAT8"):
        # SQLite REAL is an 8-byte IEEE-754 float (A2H-48, A2H-84).
        return DataType.of(K.DOUBLE_PRECISION)
    if u.startswith(("DECIMAL", "NUMERIC")):
        if _params(u) is None:
            return DataType(K.NUMERIC)
        p, s = _pscale(u)
        return DataType.numeric(p, s)
    # SQLite §3.1 type affinity fallback
    if "INT" in u:
        return DataType.of(K.BIGINT)
    if any(tok in u for tok in ("CHAR", "CLOB", "TEXT")):
        return DataType.of(K.TEXT)
    if "BLOB" in u:
        return DataType.of(K.BYTEA)
    if any(tok in u for tok in ("REAL", "FLOA", "DOUB")):
        return DataType.of(K.DOUBLE_PRECISION)
    return DataType(K.NUMERIC)


# HeliosDB/PostgreSQL target type-name parser (for DATA_TYPE/MODIFY_TYPE overrides).
def parse_target_type(spec: str) -> DataType:
    u = " ".join(spec.upper().strip().split())
    if u.startswith("CHARACTER VARYING"):
        if _params(u) is None:
            return DataType.of(K.TEXT)
        return DataType.varchar(_len(u, 255))
    if u.startswith("VARCHAR"):
        if _params(u) is None:
            return DataType.of(K.TEXT)
        return DataType.varchar(_len(u, 255))
    if u.startswith("CHARACTER") and not u.startswith("CHARACTER VARYING"):
        if _params(u) is None:
            return DataType.char(1)
        return DataType.char(_len(u, 1))
    if u.startswith("CHAR"):
        if _params(u) is None:
            return DataType.char(1)
        return DataType.char(_len(u, 1))
    if u.startswith("NUMERIC"):
        if _params(u) is None:
            return DataType(K.NUMERIC)
        p, s = _pscale(u)
        return DataType.numeric(p, s)
    if u.startswith("DECIMAL"):
        if _params(u) is None:
            return DataType(K.DECIMAL)
        p, s = _pscale(u)
        return DataType.decimal(p, s)
    base = {
        "SMALLINT": K.SMALLINT, "INT2": K.SMALLINT,
        "INTEGER": K.INTEGER, "INT": K.INTEGER, "INT4": K.INTEGER,
        "BIGINT": K.BIGINT, "INT8": K.BIGINT,
        "REAL": K.REAL, "FLOAT4": K.REAL,
        "DOUBLE PRECISION": K.DOUBLE_PRECISION, "FLOAT8": K.DOUBLE_PRECISION,
        "TEXT": K.TEXT, "BYTEA": K.BYTEA, "DATE": K.DATE,
        "TIME": K.TIME, "TIME WITHOUT TIME ZONE": K.TIME,
        "TIME WITH TIME ZONE": K.TIME, "TIMETZ": K.TIME,
        "TIMESTAMP": K.TIMESTAMP, "TIMESTAMP WITHOUT TIME ZONE": K.TIMESTAMP,
        "TIMESTAMP WITH TIME ZONE": K.TIMESTAMPTZ, "TIMESTAMPTZ": K.TIMESTAMPTZ,
        "BOOLEAN": K.BOOLEAN, "BOOL": K.BOOLEAN,
        "JSON": K.JSON, "JSONB": K.JSONB,
        "UUID": K.UUID, "INTERVAL": K.INTERVAL,
        "SERIAL": K.SERIAL, "BIGSERIAL": K.BIGSERIAL,
    }
    if u in base:
        return DataType.of(base[u])
    return DataType(K.CUSTOM, custom=spec)


MAPPERS = {
    "oracle": map_oracle_type,
    "mysql": map_mysql_type,
    "mssql": map_mssql_type,
    "postgresql": map_postgresql_type,
    "sqlite": map_sqlite_type,
}

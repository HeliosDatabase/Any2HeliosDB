#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

PGHOST="${PGHOST:-127.0.0.1}"
PGPORT="${PGPORT:-5432}"
PGUSER="${PGUSER:-postgres}"
PGPASSWORD="${PGPASSWORD:-postgres}"
PGDATABASE="${PGDATABASE:-helios_target}"
export PGPASSWORD

SRC_DB="$WORK_DIR/source.db"
CFG="$WORK_DIR/config.toml"
A2H_BIN="${A2H_BIN:-a2h}"

python3 "$SCRIPT_DIR/fixture_oracle_mysql_mssql.py" seed "$SRC_DB"

cat > "$CFG" <<EOF
[source]
dialect = "sqlite"
database = "$SRC_DB"
schema = "main"

[target]
driver = "psycopg"
host = "$PGHOST"
port = $PGPORT
dbname = "$PGDATABASE"
user = "$PGUSER"
password_env = "PGPASSWORD"

[options]
output_dir = "$WORK_DIR/migration_output"
drop_existing = true
batch_size = 500
prefer_copy = true
EOF

echo "==> 1. a2h assess"
"$A2H_BIN" assess -c "$CFG" --format json -o "$WORK_DIR/assess.json"

echo "==> 2. a2h migrate"
"$A2H_BIN" migrate -c "$CFG"

echo "==> 3. a2h test-count"
"$A2H_BIN" test-count -c "$CFG"

echo "==> 4. a2h test-data (SHA-256 parity)"
"$A2H_BIN" test-data -c "$CFG" --sample 0

echo "==> 5. CDC baseline extract + replicat"
"$A2H_BIN" extract proof_cdc -c "$CFG"
"$A2H_BIN" replicat proof_cdc -c "$CFG"

echo "==> 6. Apply live mutations + incremental CDC extract + replicat"
python3 "$SCRIPT_DIR/fixture_oracle_mysql_mssql.py" mutate "$SRC_DB"
"$A2H_BIN" extract proof_cdc -c "$CFG"
"$A2H_BIN" replicat proof_cdc -c "$CFG"

echo "==> 7. Post-CDC parity verification (test-count + SHA-256 test-data)"
"$A2H_BIN" test-count -c "$CFG"
"$A2H_BIN" test-data -c "$CFG" --sample 0

echo "PROOF_OK: assess + migrate + test-count + test-data + CDC extract/replicat passed"

# Ora2Pg Successor Proof Kit (Apache-2.0)

Self-contained, reproducible end-to-end proof demonstrating **Any2HeliosDB (`a2h`)** as a zero-JVM, zero-Kafka successor to Ora2Pg against stock PostgreSQL 16 (and HeliosDB-Nano):

1. **`a2h assess`** — Schema inventory, data-type mapping, procedural/routine gap classification, and TCO scorecard.
2. **`a2h migrate`** — Deterministic DDL + bulk data load into PostgreSQL 16.
3. **`a2h test-count`** — Source vs. target table row-count verification.
4. **`a2h test-data --sample 0`** — Per-row SHA-256 checksum comparison across all rows.
5. **CDC (`a2h extract` + `a2h replicat`)** — Baseline capture, live `INSERT`/`UPDATE`/`DELETE` mutations, incremental capture/apply, and post-CDC SHA-256 parity verification.

## Quick Start

```bash
# 1. Start PostgreSQL 16
docker compose -f demos/ora2pg-successor/docker-compose.yml up -d --wait

# 2. Run the full proof workflow
bash demos/ora2pg-successor/run_proof.sh
```

To tear down the container and temporary proof artifacts:

```bash
docker compose -f demos/ora2pg-successor/docker-compose.yml down -v
```

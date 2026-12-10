# OLTP benchmark baselines

Session-start baselines for quality-gate regression comparison
(`tools/bench_oltp.py --compare docs/benchmarks/baseline-nano.json current.json --threshold 0.97`).
Always compare against the checked-in `baseline-nano.json`, so the <=3%
degradation bound stays cumulative across a work session.

## Method

- Harness: `tools/bench_oltp.py` defaults — `rows=80`, `selects=6000`, `updates=0`,
  `reps=3` (median), literal SQL over psycopg v3, autocommit point-SELECTs after a
  1000-select warmup; populate is one multi-row-INSERT transaction (setup, not gate).
- Throwaway `heliosdb-nano start --data-dir <scratch> --port 264xx --http-port 264xx`
  executed sequentially on otherwise-idle CPU with default settings, trust auth, and
  loopback TCP under `flock .../coordination/build.lock` + `systemd-run --user --scope -p MemoryMax=24G -p MemorySwapMax=0`.
- The gate metric is **select ops/sec** (the parse->plan->execute hot path).
  `insert_bulk` is recorded for reference only (`--gate-phases` defaults to `select`).

| Edition | Server build | select ops/s | p50 ms | p95 ms | insert_bulk rows/s | JSON |
|---|---|---|---|---|---|---|
| Nano | heliosdb-nano (`~/HDB/Nano` release baseline) | 10,678.2 | 0.088 | 0.110 | 80,892 | `baseline-nano.json` |

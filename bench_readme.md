# 📊 Post Fiat Validator Benchmarking Suite

> Instruments a running testnet validator to capture consensus performance
> metrics — block sync latency, ledger close times, peer connection stability —
> and outputs structured JSON reports for Dynamic UNL scoring.

**Status:** Testnet. All collectors degrade gracefully to `SIMULATED` mode
when the node RPC is unreachable. Every live integration point is labelled
`INTEGRATION STUB`. Zero external dependencies.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                     BenchmarkSuite                               │
│                                                                  │
│  ┌──────────────────────┐                                        │
│  │  BlockSyncCollector   │  GET /block?height=N  (×10 probes)   │
│  │  → SyncLatencyMetrics │  measures RPC round-trip latency      │
│  └──────────┬────────────┘                                       │
│             │                                                    │
│  ┌──────────▼────────────┐                                        │
│  │ LedgerCloseCollector  │  polls /status over time window       │
│  │ → LedgerCloseMetrics  │  derives inter-block close durations  │
│  └──────────┬────────────┘                                       │
│             │                                                    │
│  ┌──────────▼────────────┐                                        │
│  │  PeerStabilityCollector│  GET /net_info  (×5 probes)          │
│  │  → PeerStabilityMetrics│  peer count, latency distribution    │
│  └──────────┬────────────┘                                       │
│             │                                                    │
│  ┌──────────▼────────────┐                                        │
│  │   Scoring Engine       │  3 sub-scores → composite UNL score  │
│  └──────────┬────────────┘                                       │
│             │                                                    │
│  ┌──────────▼────────────┐                                        │
│  │   JSON Export          │  pf-benchmark-report-v1              │
│  │                        │  + pf-validator-metrics-v1 compat    │
│  └──────────┬────────────┘                                       │
│             │                                                    │
│    benchmark_report.jsonl  (append-only)                         │
└──────────────────────────────────────────────────────────────────┘
```

---

## Metric Collectors

### 1. Block Sync Latency (`BlockSyncCollector`)

Times `GET /block?height=N` RPC calls to the node for the 10 most recent
blocks. Computes min/max/mean/median/p95/p99/stddev across probes.

**Live endpoint:** `{PF_NODE_RPC_URL}/block?height=N`  
**Fallback:** Gaussian-distributed simulated latencies (~45ms mean, with 1-in-5 spike events)

| Metric | Description |
|---|---|
| `median_ms` | Typical sync response time |
| `p95_ms` | Tail latency — used for UNL scoring |
| `stddev_ms` | Consistency indicator |
| `is_syncing` | Whether node is catching up |

### 2. Ledger Close Times (`LedgerCloseCollector`)

Polls `/status` at 200ms intervals over a configurable window (default 30s).
On each new block height, records the wall-clock duration since the previous
close event.

**Live endpoint:** `{PF_NODE_RPC_URL}/status`  
**Fallback:** 20 synthetic close events at ~6.5s ± 400ms jitter with occasional spikes

| Metric | Description |
|---|---|
| `mean_close_ms` | Average block time |
| `p95_close_ms` | Worst-case tail — used for scoring |
| `estimated_tps` | Mean tx count / mean close time |

### 3. Peer Stability (`PeerStabilityCollector`)

Polls `/net_info` 5 times, aggregating peer list and estimating per-peer
latency. Flags peers exceeding 500ms as high-latency.

**Live endpoint:** `{PF_NODE_RPC_URL}/net_info`  
**Fallback:** 6-node simulated roster with realistic latency distribution

| Metric | Description |
|---|---|
| `total_peers` | Active connections |
| `p95_latency_ms` | Tail peer latency |
| `high_latency_peers` | Count >500ms — penalty to score |
| `persistent_peers` | Stable, configured peers |

---

## UNL Scoring

Three sub-scores (0.0–1.0) combine into a weighted composite:

| Sub-score | Input metric | Weight |
|---|---|---|
| `sync_latency_score` | median sync latency (log scale) | 30% |
| `ledger_close_score` | p95 close time vs 6.5s target | 40% |
| `peer_stability_score` | peer count + latency quality | 30% |

```
composite = sync × 0.30 + ledger × 0.40 + peer × 0.30
```

A score of **1.0** = perfectly healthy node. The composite is written
into `dashboard_compat.extra.benchmark_composite_score` for direct
consumption by the Dynamic UNL ranking algorithm.

---

## Output Schemas

### `pf-benchmark-report-v1` (full report)

```json
{
  "schema_version": "pf-benchmark-report-v1",
  "report_id": "bench-<unix_ts>",
  "unl_scores": {
    "composite_score": 0.7843,
    "sync_latency_score": 0.8261,
    "ledger_close_score": 0.7510,
    "peer_stability_score": 0.7762
  },
  "benchmarks": { "block_sync_latency": {}, "ledger_close_times": {}, "peer_stability": {} },
  "samples": { "sync_latency": [], "ledger_close": [], "peer_snapshot": [] },
  "dashboard_compat": { "schema_version": "pf-validator-metrics-v1", "..." : "..." }
}
```

### `dashboard_compat` block — `pf-validator-metrics-v1`

This nested block is a **valid** Health Dashboard input. Pass it directly to
`ValidatorHealthDashboard` as a `ValidatorMetrics` object:

```python
from validator_health import ValidatorMetrics
import json

report = json.loads(report_line)
compat = report["dashboard_compat"]
metrics = ValidatorMetrics(**{k: compat[k] for k in ValidatorMetrics.__dataclass_fields__})
```

The `extra` dict carries benchmark-specific fields (composite score, p95 values)
that the Health Dashboard passes through without modification.

---

## Quick Start

```bash
# Zero dependencies

# Simulated run (no node required) — prints full report JSON
python validator_benchmark.py --simulate

# Export simulated report to file
python validator_benchmark.py --simulate --export my_report.json

# Live run against local testnet node
export PF_NODE_RPC_URL=http://localhost:26657
python validator_benchmark.py

# Continuous daemon (default 60s interval)
python validator_benchmark.py --daemon

# Simulated daemon
python validator_benchmark.py --simulate --daemon
```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `PF_NODE_RPC_URL` | `http://localhost:26657` | **[INTEGRATION STUB]** CometBFT RPC |
| `PF_NODE_API_URL` | `http://localhost:1317` | **[INTEGRATION STUB]** Cosmos REST API |
| `PF_NODE_ID` | `pf1val_testnet_local` | Your validator address |
| `PF_MONIKER` | `local-testnet-node` | Human label |
| `PF_NETWORK` | `postfiat-testnet-1` | Chain ID |
| `BENCH_SYNC_PROBES` | `10` | Block sync probe count |
| `BENCH_LEDGER_SECS` | `30` | Ledger close sampling window (seconds) |
| `BENCH_PEER_PROBES` | `5` | Peer stability probe count |
| `BENCH_HTTP_TIMEOUT` | `5.0` | Per-request HTTP timeout (seconds) |
| `BENCH_POLL_INTERVAL` | `60` | Daemon polling interval (seconds) |
| `BENCH_REPORT_PATH` | `benchmark_report.jsonl` | Append-only output log |

---

## Connecting to the Validator Health Dashboard

The benchmarking suite and Health Dashboard are designed to compose:

```
validator_benchmark.py  ──►  benchmark_report.jsonl
                                      │
                               dashboard_compat {}
                                      │
                                      ▼
                          ValidatorHealthDashboard
                          validator_health.py
                                      │
                              ThresholdEngine
                              (6 health rules)
                                      │
                              pf-validator-signal-v1
                                      │
                         Task Node Signal Consumer
                         signal_consumer.py
```

**Integration steps:**

1. Run `validator_benchmark.py --daemon` alongside `validator_health.py --daemon`
2. Point `validator_health.py` at the `benchmark_report.jsonl` file or pipe
   `dashboard_compat` blocks directly into its `ValidatorMetrics` dataclass
3. The Health Dashboard will apply its threshold rules (uptime, latency, missed
   blocks, peer count) using benchmark-derived values, and emit
   `pf-validator-signal-v1` alerts when thresholds are breached
4. Those signals flow into the Task Node Signal Consumer for routing

---

## Integration Stubs

Search `INTEGRATION STUB` in `validator_benchmark.py` — there are **4**:

| Location | Replace with |
|---|---|
| `BenchConfig.node_rpc_url` | Live CometBFT RPC URL |
| `BenchConfig.node_api_url` | Live Cosmos REST API URL |
| `PeerStabilityCollector._collect_live` latency estimate | Real ping/roundtrip RPC call |
| `dashboard_compat.missed_blocks` / `voting_power` | Chain state query via LCD or gRPC |

---

## File Structure

```
pf-validator-benchmark/
├── validator_benchmark.py    ← complete suite (single file, zero deps)
├── benchmark_report.jsonl    ← append-only output (auto-created)
├── sample_report.json        ← example output from simulated run
├── .env.example
└── README.md
```

*Post Fiat Validator Benchmarking Suite — empirical consensus performance data for Dynamic UNL scoring.*

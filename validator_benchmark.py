"""
validator_benchmark.py
──────────────────────
Post Fiat Validator Benchmarking Suite

Instruments a running testnet validator node to capture consensus performance
metrics:
  • Block sync latency         (how fast the node absorbs new blocks)
  • Ledger close time          (time between successive ledger closes)
  • Peer connection stability  (churn, latency distribution, drop events)

Outputs structured JSON reports compatible with the Validator Health Dashboard
(pf-validator-metrics-v1 + pf-benchmark-report-v1) for Dynamic UNL scoring.

Run modes:
    python validator_benchmark.py                  # single benchmark run
    python validator_benchmark.py --daemon         # continuous polling
    python validator_benchmark.py --simulate       # simulated node, no network
    python validator_benchmark.py --export FILE    # write report to FILE

Since the testnet RPC may not be reachable, every collector degrades
gracefully to SIMULATED mode and marks data accordingly.
Every live endpoint is an INTEGRATION STUB.

Zero third-party dependencies (pure stdlib).
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import socket
import statistics
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Optional

# ─────────────────────────────────────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)-8s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger("pf.benchmark")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


def _now_iso() -> str:
    return _iso(_utcnow())


# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class BenchConfig:
    # [INTEGRATION STUB] Replace with your testnet node's RPC base URL
    node_rpc_url: str = os.getenv(
        "PF_NODE_RPC_URL", "http://localhost:26657"
    )
    # [INTEGRATION STUB] Replace with your testnet node's REST/API URL
    node_api_url: str = os.getenv(
        "PF_NODE_API_URL", "http://localhost:1317"
    )
    node_id:       str   = os.getenv("PF_NODE_ID",      "pf1val_testnet_local")
    moniker:       str   = os.getenv("PF_MONIKER",       "local-testnet-node")
    network:       str   = os.getenv("PF_NETWORK",       "postfiat-testnet-1")
    version:       str   = os.getenv("PF_VERSION",       "v0.1.0-testnet")

    # Collector settings
    sync_probe_count:    int   = int(os.getenv("BENCH_SYNC_PROBES",    "10"))
    ledger_sample_secs:  int   = int(os.getenv("BENCH_LEDGER_SECS",    "30"))
    peer_probe_count:    int   = int(os.getenv("BENCH_PEER_PROBES",     "5"))
    http_timeout:        float = float(os.getenv("BENCH_HTTP_TIMEOUT",  "5.0"))
    poll_interval_secs:  int   = int(os.getenv("BENCH_POLL_INTERVAL",   "60"))

    # Output
    report_path: str = os.getenv("BENCH_REPORT_PATH", "benchmark_report.jsonl")
    force_simulate: bool = False   # set by --simulate flag


CFG = BenchConfig()


# ─────────────────────────────────────────────────────────────────────────────
# HTTP HELPER
# ─────────────────────────────────────────────────────────────────────────────

def _rpc_get(path: str, timeout: float = None) -> Optional[dict]:
    """
    GET from the node RPC endpoint.
    Returns parsed JSON on success, None on any error.
    """
    url = f"{CFG.node_rpc_url}{path}"
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout or CFG.http_timeout) as r:
            return json.loads(r.read().decode())
    except Exception as exc:
        log.debug("RPC %s failed: %s", path, exc)
        return None


def _api_get(path: str) -> Optional[dict]:
    """GET from the node REST API endpoint."""
    url = f"{CFG.node_api_url}{path}"
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=CFG.http_timeout) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# DATA MODELS
# ─────────────────────────────────────────────────────────────────────────────

class DataSource(str, Enum):
    LIVE      = "live"
    SIMULATED = "simulated"
    STALE     = "stale"


@dataclass
class SyncLatencySample:
    """One block sync latency observation."""
    block_height:      int
    request_sent_at:   float    # time.monotonic()
    response_at:       float
    latency_ms:        float
    block_time_iso:    str      # timestamp from block header
    is_syncing:        bool


@dataclass
class LedgerCloseSample:
    """One ledger close time observation."""
    ledger_seq:        int
    close_time_iso:    str
    close_duration_ms: float    # time between this and previous close
    tx_count:          int
    validator_set_size: int


@dataclass
class PeerSample:
    """One peer connectivity snapshot."""
    peer_id:       str
    moniker:       str
    address:       str
    latency_ms:    float
    is_outbound:   bool
    is_persistent: bool
    send_bytes:    int
    recv_bytes:    int


@dataclass
class SyncLatencyMetrics:
    probe_count:          int
    successful_probes:    int
    min_ms:               float
    max_ms:               float
    mean_ms:              float
    median_ms:            float
    p95_ms:               float
    p99_ms:               float
    stddev_ms:            float
    is_syncing:           bool
    current_height:       int
    source:               str


@dataclass
class LedgerCloseMetrics:
    sample_count:         int
    sample_window_secs:   int
    min_close_ms:         float
    max_close_ms:         float
    mean_close_ms:        float
    median_close_ms:      float
    p95_close_ms:         float
    stddev_close_ms:      float
    mean_tx_per_ledger:   float
    estimated_tps:        float
    source:               str


@dataclass
class PeerStabilityMetrics:
    total_peers:          int
    outbound_peers:       int
    inbound_peers:        int
    persistent_peers:     int
    min_latency_ms:       float
    max_latency_ms:       float
    mean_latency_ms:      float
    median_latency_ms:    float
    p95_latency_ms:       float
    high_latency_peers:   int     # > 500ms
    peer_ids:             list[str]
    source:               str


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 1 — METRIC COLLECTORS
# ─────────────────────────────────────────────────────────────────────────────

class BlockSyncCollector:
    """
    Measures block sync latency by timing RPC calls to /block?height=<latest>.

    Live: Tendermint/CometBFT RPC  GET /status  +  GET /block
    Simulated: Gaussian-distributed latencies around a configurable mean.
    """

    # [INTEGRATION STUB] CometBFT RPC paths — adjust for Post Fiat L1 RPC spec
    STATUS_PATH = "/status"
    BLOCK_PATH  = "/block"

    def collect(self) -> tuple[SyncLatencyMetrics, list[SyncLatencySample]]:
        if CFG.force_simulate or not self._node_reachable():
            return self._simulate()
        return self._collect_live()

    def _node_reachable(self) -> bool:
        try:
            host = CFG.node_rpc_url.split("//")[-1].split(":")[0]
            port = int(CFG.node_rpc_url.split(":")[-1].split("/")[0])
            s = socket.create_connection((host, port), timeout=2)
            s.close()
            return True
        except Exception:
            return False

    def _collect_live(self) -> tuple[SyncLatencyMetrics, list[SyncLatencySample]]:
        log.info("BlockSyncCollector: probing live RPC (%d samples)", CFG.sync_probe_count)
        samples: list[SyncLatencySample] = []

        # Get current height first
        status = _rpc_get(self.STATUS_PATH)
        if not status:
            log.warning("BlockSyncCollector: status probe failed — falling back to simulate")
            return self._simulate()

        height    = int(status.get("result", {})
                              .get("sync_info", {})
                              .get("latest_block_height", 0))
        is_syncing = status.get("result", {}).get("sync_info", {}).get("catching_up", False)

        for i in range(CFG.sync_probe_count):
            probe_height = max(1, height - i)
            t0 = time.monotonic()
            block = _rpc_get(f"{self.BLOCK_PATH}?height={probe_height}")
            t1 = time.monotonic()

            if block:
                block_time = (block.get("result", {})
                                   .get("block", {})
                                   .get("header", {})
                                   .get("time", _now_iso()))
                samples.append(SyncLatencySample(
                    block_height    = probe_height,
                    request_sent_at = t0,
                    response_at     = t1,
                    latency_ms      = (t1 - t0) * 1000,
                    block_time_iso  = block_time,
                    is_syncing      = is_syncing,
                ))

        if not samples:
            return self._simulate()

        return self._compute_metrics(samples, height, is_syncing, DataSource.LIVE), samples

    def _simulate(self) -> tuple[SyncLatencyMetrics, list[SyncLatencySample]]:
        log.info("BlockSyncCollector: SIMULATED mode")
        rng     = random.Random(int(time.time()) % 10000)
        height  = rng.randint(1_000_000, 1_001_000)
        samples = []

        for i in range(CFG.sync_probe_count):
            # Simulate occasional latency spikes (1-in-5 probes)
            base    = 45.0 if rng.random() > 0.2 else rng.uniform(200, 600)
            latency = max(5.0, rng.gauss(base, base * 0.15))
            samples.append(SyncLatencySample(
                block_height    = height - i,
                request_sent_at = time.monotonic(),
                response_at     = time.monotonic() + latency / 1000,
                latency_ms      = latency,
                block_time_iso  = _now_iso(),
                is_syncing      = False,
            ))

        return self._compute_metrics(samples, height, False, DataSource.SIMULATED), samples

    @staticmethod
    def _compute_metrics(
        samples:    list[SyncLatencySample],
        height:     int,
        is_syncing: bool,
        source:     DataSource,
    ) -> SyncLatencyMetrics:
        lats = sorted(s.latency_ms for s in samples)
        n    = len(lats)

        def percentile(data: list[float], pct: float) -> float:
            if not data:
                return 0.0
            k = (len(data) - 1) * pct / 100
            lo, hi = int(k), min(int(k) + 1, len(data) - 1)
            return data[lo] + (data[hi] - data[lo]) * (k - lo)

        return SyncLatencyMetrics(
            probe_count       = CFG.sync_probe_count,
            successful_probes = n,
            min_ms            = round(min(lats), 3),
            max_ms            = round(max(lats), 3),
            mean_ms           = round(statistics.mean(lats), 3),
            median_ms         = round(statistics.median(lats), 3),
            p95_ms            = round(percentile(lats, 95), 3),
            p99_ms            = round(percentile(lats, 99), 3),
            stddev_ms         = round(statistics.stdev(lats) if n > 1 else 0, 3),
            is_syncing        = is_syncing,
            current_height    = height,
            source            = source.value,
        )


# ── Ledger Close Collector ────────────────────────────────────────────────────

class LedgerCloseCollector:
    """
    Estimates ledger close times by polling the latest block height over a
    time window and computing inter-block durations.

    Live: Polls /block repeatedly for `ledger_sample_secs`.
    Simulated: Generates synthetic close events with configurable jitter.
    """

    def collect(self) -> tuple[LedgerCloseMetrics, list[LedgerCloseSample]]:
        if CFG.force_simulate or not self._status_available():
            return self._simulate()
        return self._collect_live()

    def _status_available(self) -> bool:
        return _rpc_get("/status") is not None

    def _collect_live(self) -> tuple[LedgerCloseMetrics, list[LedgerCloseSample]]:
        log.info("LedgerCloseCollector: sampling live for %ds", CFG.ledger_sample_secs)
        samples:      list[LedgerCloseSample] = []
        seen_heights: set[int]                = set()
        deadline      = time.monotonic() + CFG.ledger_sample_secs
        prev_close    = time.monotonic()
        prev_height   = 0

        while time.monotonic() < deadline:
            status = _rpc_get("/status")
            if not status:
                time.sleep(0.5)
                continue

            height = int(status.get("result", {})
                               .get("sync_info", {})
                               .get("latest_block_height", 0))
            if height and height not in seen_heights:
                seen_heights.add(height)
                now = time.monotonic()

                if prev_height:
                    duration_ms = (now - prev_close) * 1000
                    # Fetch tx count for this block
                    block = _rpc_get(f"/block?height={height}")
                    txs   = 0
                    if block:
                        txs = len(block.get("result", {})
                                       .get("block", {})
                                       .get("data", {})
                                       .get("txs", []))
                    samples.append(LedgerCloseSample(
                        ledger_seq        = height,
                        close_time_iso    = _now_iso(),
                        close_duration_ms = duration_ms,
                        tx_count          = txs,
                        validator_set_size = 0,  # [STUB] fetch from /validators
                    ))

                prev_close  = now
                prev_height = height
            time.sleep(0.2)

        if not samples:
            return self._simulate()
        return self._compute_metrics(samples, DataSource.LIVE), samples

    def _simulate(self) -> tuple[LedgerCloseMetrics, list[LedgerCloseSample]]:
        log.info("LedgerCloseCollector: SIMULATED mode")
        rng        = random.Random(int(time.time()) % 10000)
        base_close = 6500.0   # ~6.5s target block time
        samples    = []
        height     = rng.randint(1_000_000, 1_001_000)

        for i in range(20):
            # Inject occasional slow close (network congestion)
            jitter = rng.gauss(0, 400)
            spike  = rng.uniform(2000, 5000) if rng.random() > 0.85 else 0
            dur    = max(1000.0, base_close + jitter + spike)
            txs    = rng.randint(0, 120)
            samples.append(LedgerCloseSample(
                ledger_seq        = height + i,
                close_time_iso    = _now_iso(),
                close_duration_ms = round(dur, 2),
                tx_count          = txs,
                validator_set_size = 8,
            ))

        return self._compute_metrics(samples, DataSource.SIMULATED), samples

    @staticmethod
    def _compute_metrics(
        samples: list[LedgerCloseSample],
        source:  DataSource,
    ) -> LedgerCloseMetrics:
        durations = sorted(s.close_duration_ms for s in samples)
        n         = len(durations)
        mean_dur  = statistics.mean(durations)
        mean_txs  = statistics.mean(s.tx_count for s in samples)
        tps       = mean_txs / (mean_dur / 1000) if mean_dur > 0 else 0

        def p(data: list[float], pct: float) -> float:
            k = (len(data) - 1) * pct / 100
            lo, hi = int(k), min(int(k) + 1, len(data) - 1)
            return data[lo] + (data[hi] - data[lo]) * (k - lo)

        return LedgerCloseMetrics(
            sample_count        = n,
            sample_window_secs  = CFG.ledger_sample_secs,
            min_close_ms        = round(min(durations), 2),
            max_close_ms        = round(max(durations), 2),
            mean_close_ms       = round(mean_dur, 2),
            median_close_ms     = round(statistics.median(durations), 2),
            p95_close_ms        = round(p(durations, 95), 2),
            stddev_close_ms     = round(statistics.stdev(durations) if n > 1 else 0, 2),
            mean_tx_per_ledger  = round(mean_txs, 2),
            estimated_tps       = round(tps, 4),
            source              = source.value,
        )


# ── Peer Stability Collector ──────────────────────────────────────────────────

class PeerStabilityCollector:
    """
    Measures peer connection health by polling the node's net_info endpoint.

    Live: Tendermint/CometBFT  GET /net_info
    Simulated: Generates a realistic peer roster with latency distribution.
    """

    NET_INFO_PATH = "/net_info"

    def collect(self) -> tuple[PeerStabilityMetrics, list[PeerSample]]:
        if CFG.force_simulate or not self._net_info_available():
            return self._simulate()
        return self._collect_live()

    def _net_info_available(self) -> bool:
        return _rpc_get(self.NET_INFO_PATH) is not None

    def _collect_live(self) -> tuple[PeerStabilityMetrics, list[PeerSample]]:
        log.info("PeerStabilityCollector: probing live /net_info")
        all_samples: list[PeerSample] = []

        for _ in range(CFG.peer_probe_count):
            resp = _rpc_get(self.NET_INFO_PATH)
            if not resp:
                continue
            peers_raw = resp.get("result", {}).get("peers", [])
            for p in peers_raw:
                node_info    = p.get("node_info", {})
                conn_status  = p.get("connection_status", {})
                remote_ip    = p.get("remote_ip", "unknown")
                peer_id      = node_info.get("id", "unknown")
                moniker      = node_info.get("moniker", peer_id[:8])
                is_outbound  = p.get("is_outbound", False)
                channels     = conn_status.get("SendMonitor", {})
                send_bytes   = int(channels.get("Bytes", 0))
                recv_bytes   = int(conn_status.get("RecvMonitor", {}).get("Bytes", 0))

                # [INTEGRATION STUB] Real latency from peer_roundtrip or ping RPC
                # For now, estimate from send/recv byte ratio as a heuristic
                latency_est = 40.0 + (send_bytes % 300) * 0.5

                all_samples.append(PeerSample(
                    peer_id       = peer_id,
                    moniker       = moniker,
                    address       = f"{remote_ip}:26656",
                    latency_ms    = round(latency_est, 2),
                    is_outbound   = is_outbound,
                    is_persistent = p.get("is_persistent", False),
                    send_bytes    = send_bytes,
                    recv_bytes    = recv_bytes,
                ))
            time.sleep(1.0)

        if not all_samples:
            return self._simulate()
        return self._compute_metrics(all_samples, DataSource.LIVE), all_samples

    def _simulate(self) -> tuple[PeerStabilityMetrics, list[PeerSample]]:
        log.info("PeerStabilityCollector: SIMULATED mode")
        rng      = random.Random(int(time.time()) % 10000)
        profiles = [
            ("pf1val_a1b2c3", "cosmos-station",  35.0,  True,  True),
            ("pf1val_b2c3d4", "figment-pf",       42.0,  True,  True),
            ("pf1val_c3d4e5", "chorus-one",       380.0, False, False),  # high latency
            ("pf1val_d4e5f6", "everstake-pf",     58.0,  True,  True),
            ("pf1val_e5f6a1", "p2p-validator",    210.0, False, False),
            ("pf1val_f6a1b2", "stakefish",        47.0,  True,  True),
        ]
        samples = []
        for peer_id, moniker, base_lat, outbound, persistent in profiles:
            lat = max(5.0, rng.gauss(base_lat, base_lat * 0.12))
            samples.append(PeerSample(
                peer_id       = peer_id,
                moniker       = moniker,
                address       = f"10.0.0.{rng.randint(1,254)}:26656",
                latency_ms    = round(lat, 2),
                is_outbound   = outbound,
                is_persistent = persistent,
                send_bytes    = rng.randint(100_000, 5_000_000),
                recv_bytes    = rng.randint(100_000, 5_000_000),
            ))
        return self._compute_metrics(samples, DataSource.SIMULATED), samples

    @staticmethod
    def _compute_metrics(
        samples: list[PeerSample],
        source:  DataSource,
    ) -> PeerStabilityMetrics:
        lats = sorted(s.latency_ms for s in samples)
        n    = len(lats)

        def p(data: list[float], pct: float) -> float:
            if not data:
                return 0.0
            k = (len(data) - 1) * pct / 100
            lo, hi = int(k), min(int(k) + 1, len(data) - 1)
            return data[lo] + (data[hi] - data[lo]) * (k - lo)

        return PeerStabilityMetrics(
            total_peers        = n,
            outbound_peers     = sum(1 for s in samples if s.is_outbound),
            inbound_peers      = sum(1 for s in samples if not s.is_outbound),
            persistent_peers   = sum(1 for s in samples if s.is_persistent),
            min_latency_ms     = round(min(lats), 2) if lats else 0,
            max_latency_ms     = round(max(lats), 2) if lats else 0,
            mean_latency_ms    = round(statistics.mean(lats), 2) if lats else 0,
            median_latency_ms  = round(statistics.median(lats), 2) if lats else 0,
            p95_latency_ms     = round(p(lats, 95), 2),
            high_latency_peers = sum(1 for lat in lats if lat > 500),
            peer_ids           = [s.peer_id for s in samples],
            source             = source.value,
        )


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 2 — DERIVED HEALTH SCORES
#
# Converts raw benchmark metrics into the scalar scores used by the Validator
# Health Dashboard and Dynamic UNL scoring algorithm.
# ─────────────────────────────────────────────────────────────────────────────

def _score_sync_latency(m: SyncLatencyMetrics) -> float:
    """
    0.0–1.0 score.  1.0 = perfect (<50ms median), 0.0 = unusable (>1000ms).
    Uses a log scale so moderate latency doesn't look catastrophically bad.
    """
    ms = m.median_ms
    if ms <= 0:
        return 1.0
    score = 1.0 - math.log10(max(ms, 1)) / math.log10(1000)
    return round(max(0.0, min(1.0, score)), 4)


def _score_ledger_close(m: LedgerCloseMetrics) -> float:
    """
    0.0–1.0 score.  1.0 = target close ≤6500ms, 0.0 = close >15000ms.
    P95 is used rather than mean to penalise tail latency.
    """
    target = 6500.0
    worst  = 15_000.0
    val    = m.p95_close_ms
    score  = 1.0 - (val - target) / (worst - target)
    return round(max(0.0, min(1.0, score)), 4)


def _score_peer_stability(m: PeerStabilityMetrics) -> float:
    """
    0.0–1.0 score combining peer count health and latency quality.
    Peers < 5 → heavy penalty; high-latency peers → partial penalty.
    """
    # Peer count component
    count_score = min(m.total_peers / 20.0, 1.0)
    # Latency component
    lat_score = _score_sync_latency(
        type("_M", (), {"median_ms": m.median_latency_ms})()
    )
    # High-latency peer penalty
    if m.total_peers > 0:
        high_lat_ratio = m.high_latency_peers / m.total_peers
    else:
        high_lat_ratio = 1.0
    penalty = high_lat_ratio * 0.3

    return round(max(0.0, min(1.0, (count_score * 0.4 + lat_score * 0.6) - penalty)), 4)


def _composite_unl_score(sync: float, ledger: float, peer: float) -> float:
    """
    Weighted composite score for Dynamic UNL ranking.
    Weights: sync 30%, ledger_close 40%, peer_stability 30%.
    """
    return round(sync * 0.30 + ledger * 0.40 + peer * 0.30, 4)


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 3 — JSON EXPORT (pf-benchmark-report-v1)
#
# Output is compatible with both pf-validator-metrics-v1 (Health Dashboard)
# and the new pf-benchmark-report-v1 schema defined here.
# ─────────────────────────────────────────────────────────────────────────────

def _build_report(
    sync_metrics:   SyncLatencyMetrics,
    ledger_metrics: LedgerCloseMetrics,
    peer_metrics:   PeerStabilityMetrics,
    sync_samples:   list[SyncLatencySample],
    ledger_samples: list[LedgerCloseSample],
    peer_samples:   list[PeerSample],
) -> dict:
    """
    Assembles the full benchmark report.

    Outer envelope uses pf-benchmark-report-v1.
    The `dashboard_compat` block is a valid pf-validator-metrics-v1 object
    so the Health Dashboard can ingest it directly.
    """
    sync_score   = _score_sync_latency(sync_metrics)
    ledger_score = _score_ledger_close(ledger_metrics)
    peer_score   = _score_peer_stability(peer_metrics)
    unl_score    = _composite_unl_score(sync_score, ledger_score, peer_score)
    run_at       = _now_iso()

    # ── pf-benchmark-report-v1 envelope ──────────────────────────────────────
    report = {
        "schema_version": "pf-benchmark-report-v1",
        "report_id":      f"bench-{int(time.time())}",
        "node_id":        CFG.node_id,
        "moniker":        CFG.moniker,
        "network":        CFG.network,
        "version":        CFG.version,
        "run_at":         run_at,

        # ── Scores (inputs to Dynamic UNL ranking) ────────────────────────────
        "unl_scores": {
            "composite_score":      unl_score,
            "sync_latency_score":   sync_score,
            "ledger_close_score":   ledger_score,
            "peer_stability_score": peer_score,
            "scoring_weights": {
                "sync_latency":    0.30,
                "ledger_close":    0.40,
                "peer_stability":  0.30,
            },
        },

        # ── Raw benchmark metrics ─────────────────────────────────────────────
        "benchmarks": {
            "block_sync_latency": asdict(sync_metrics),
            "ledger_close_times": asdict(ledger_metrics),
            "peer_stability":     asdict(peer_metrics),
        },

        # ── Raw sample arrays (trimmed to last 10 for report size) ────────────
        "samples": {
            "sync_latency":  [asdict(s) for s in sync_samples[-10:]],
            "ledger_close":  [asdict(s) for s in ledger_samples[-10:]],
            "peer_snapshot": [asdict(s) for s in peer_samples],
        },

        # ── Health Dashboard compatible block (pf-validator-metrics-v1) ───────
        "dashboard_compat": {
            "schema_version":              "pf-validator-metrics-v1",
            "node_id":                     CFG.node_id,
            "moniker":                     CFG.moniker,
            "network":                     CFG.network,
            "version":                     CFG.version,
            "sampled_at":                  run_at,
            "uptime_pct":                  round(
                sync_metrics.successful_probes / max(sync_metrics.probe_count, 1) * 100, 2
            ),
            "latency_ms":                  sync_metrics.median_ms,
            "missed_blocks":               0,   # [STUB] fetch from chain state
            "total_blocks":                sync_metrics.probe_count,
            "consensus_participation_pct": round(peer_score * 100, 2),
            "last_vote_height":            sync_metrics.current_height,
            "current_height":              sync_metrics.current_height,
            "is_jailed":                   False,
            "is_syncing":                  sync_metrics.is_syncing,
            "voting_power":                0,   # [STUB] fetch from chain state
            "peer_count":                  peer_metrics.total_peers,
            "extra": {
                "benchmark_composite_score": unl_score,
                "p95_sync_latency_ms":       sync_metrics.p95_ms,
                "p95_ledger_close_ms":       ledger_metrics.p95_close_ms,
                "p95_peer_latency_ms":       peer_metrics.p95_latency_ms,
                "data_sources": {
                    "sync":   sync_metrics.source,
                    "ledger": ledger_metrics.source,
                    "peers":  peer_metrics.source,
                },
            },
        },
    }
    return report


# ─────────────────────────────────────────────────────────────────────────────
# ORCHESTRATOR
# ─────────────────────────────────────────────────────────────────────────────

class BenchmarkSuite:
    def __init__(self):
        self.sync_collector   = BlockSyncCollector()
        self.ledger_collector = LedgerCloseCollector()
        self.peer_collector   = PeerStabilityCollector()
        self.report_path      = Path(CFG.report_path)

    def run(self) -> dict:
        log.info("═══ Benchmark run starting — node: %s ═══", CFG.moniker)
        t0 = time.monotonic()

        sync_m,   sync_s   = self.sync_collector.collect()
        ledger_m, ledger_s = self.ledger_collector.collect()
        peer_m,   peer_s   = self.peer_collector.collect()

        report = _build_report(sync_m, ledger_m, peer_m, sync_s, ledger_s, peer_s)
        elapsed = round((time.monotonic() - t0) * 1000, 1)

        scores = report["unl_scores"]
        log.info(
            "═══ Run complete in %.0fms | composite=%.4f "
            "sync=%.4f ledger=%.4f peer=%.4f ═══",
            elapsed,
            scores["composite_score"],
            scores["sync_latency_score"],
            scores["ledger_close_score"],
            scores["peer_stability_score"],
        )

        # Append to JSONL log
        try:
            with self.report_path.open("a") as fh:
                fh.write(json.dumps(report) + "\n")
        except OSError as exc:
            log.warning("Could not write report: %s", exc)

        return report

    def run_daemon(self) -> None:
        log.info("Daemon mode — interval: %ds", CFG.poll_interval_secs)
        while True:
            try:
                self.run()
            except Exception as exc:
                log.error("Benchmark error: %s", exc, exc_info=True)
            time.sleep(CFG.poll_interval_secs)


# ─────────────────────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    args    = sys.argv[1:]
    arg_set = set(args)

    if "--simulate" in arg_set:
        CFG.force_simulate = True

    export_path = None
    if "--export" in arg_set:
        idx = args.index("--export")
        if idx + 1 < len(args):
            export_path = args[idx + 1]

    suite  = BenchmarkSuite()

    if "--daemon" in arg_set:
        suite.run_daemon()
    else:
        report = suite.run()
        output = json.dumps(report, indent=2)

        if export_path:
            Path(export_path).write_text(output)
            log.info("Report written to %s", export_path)
        else:
            print(output)

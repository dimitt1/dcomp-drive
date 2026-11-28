"""Coletor de métricas de observabilidade do Controlador: latência, vazão e tempo de recuperação (RF11, RF12)."""

from __future__ import annotations

import math
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

BYTES_PER_MB = 1024.0 * 1024.0
DEFAULT_WINDOW_SEC = 60.0
MAX_SAMPLES = 2000


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_values[low]
    weight = rank - low
    return sorted_values[low] * (1.0 - weight) + sorted_values[high] * weight


def _summarize_samples(samples: deque[float], total_count: int) -> dict[str, Any]:
    if not samples:
        return {
            "count": total_count,
            "avg": 0.0,
            "min": 0.0,
            "max": 0.0,
            "p50": 0.0,
            "p95": 0.0,
            "p99": 0.0,
            "last": 0.0,
        }
    ordered = sorted(samples)
    return {
        "count": total_count,
        "avg": round(sum(ordered) / len(ordered), 3),
        "min": round(ordered[0], 3),
        "max": round(ordered[-1], 3),
        "p50": round(_percentile(ordered, 50.0), 3),
        "p95": round(_percentile(ordered, 95.0), 3),
        "p99": round(_percentile(ordered, 99.0), 3),
        "last": round(samples[-1], 3),
    }


class ControllerMetrics:
    """Mantém métricas em memória com uso limitado de RAM para `GET /metrics`."""

    def __init__(self, max_samples: int = MAX_SAMPLES, window_sec: float = DEFAULT_WINDOW_SEC) -> None:
        self._max_samples = max_samples
        self._window_sec = window_sec
        self.reset()

    def reset(self) -> None:
        self._started_at = time.perf_counter()

        # Latência HTTP (ms)
        self._http_requests_total: int = 0
        self._http_errors_total: int = 0
        self._http_latencies_ms: deque[float] = deque(maxlen=self._max_samples)
        self._route_counts: dict[str, int] = {}
        self._route_errors: dict[str, int] = {}
        self._route_latencies_ms: dict[str, deque[float]] = {}
        self._recent_request_ts: deque[float] = deque()

        # Vazão e latência de escrita confirmada (allocate -> commit)
        self._committed_files_total: int = 0
        self._committed_blocks_total: int = 0
        self._committed_bytes_total: int = 0
        self._committed_duration_sec_total: float = 0.0
        self._write_e2e_latencies_ms: deque[float] = deque(maxlen=self._max_samples)
        self._recent_writes: deque[tuple[float, int]] = deque()

        # Recuperação e re-replicação
        self._node_failures_detected_total: int = 0
        self._corruptions_reported_total: int = 0
        self._dead_node_reregistrations_forced_total: int = 0
        self._replicated_blocks_total: int = 0
        self._failed_replications_total: int = 0
        self._replicated_bytes_total: int = 0
        self._replicated_duration_sec_total: float = 0.0
        self._block_replication_durations_sec: deque[float] = deque(maxlen=self._max_samples)
        self._recent_replications: deque[tuple[float, int]] = deque()

        # Janela de recuperação ponta a ponta por arquivo (detecção -> HEALTHY)
        self._degraded_since: dict[str, float] = {}
        self._entry_recovery_total: int = 0
        self._entry_recovery_durations_sec: deque[float] = deque(maxlen=self._max_samples)
        self._last_failure_detected_at: str | None = None
        self._last_recovery_completed_at: str | None = None

    def _prune_window(self, now: float) -> None:
        cutoff = now - self._window_sec
        while self._recent_request_ts and self._recent_request_ts[0] < cutoff:
            self._recent_request_ts.popleft()
        while self._recent_writes and self._recent_writes[0][0] < cutoff:
            self._recent_writes.popleft()
        while self._recent_replications and self._recent_replications[0][0] < cutoff:
            self._recent_replications.popleft()

    def record_request(self, route_key: str, duration_ms: float, status_code: int) -> None:
        now = time.perf_counter()
        safe_ms = max(0.0, float(duration_ms))

        self._http_requests_total += 1
        self._http_latencies_ms.append(safe_ms)
        self._recent_request_ts.append(now)

        self._route_counts[route_key] = self._route_counts.get(route_key, 0) + 1
        if route_key not in self._route_latencies_ms:
            self._route_latencies_ms[route_key] = deque(maxlen=self._max_samples)
        self._route_latencies_ms[route_key].append(safe_ms)

        if status_code >= 400:
            self._http_errors_total += 1
            self._route_errors[route_key] = self._route_errors.get(route_key, 0) + 1

        self._prune_window(now)

    def record_file_commit(
        self,
        *,
        size_bytes: int,
        blocks_count: int,
        duration_sec: float,
    ) -> None:
        now = time.perf_counter()
        safe_bytes = max(0, int(size_bytes))
        safe_blocks = max(0, int(blocks_count))
        safe_duration = max(0.0001, float(duration_sec))

        self._committed_files_total += 1
        self._committed_blocks_total += safe_blocks
        self._committed_bytes_total += safe_bytes
        self._committed_duration_sec_total += safe_duration
        self._write_e2e_latencies_ms.append(safe_duration * 1000.0)
        self._recent_writes.append((now, safe_bytes))
        self._prune_window(now)

    def record_node_failure(self, node_id: str, affected_entry_ids: set[UUID] | list[UUID] | None = None) -> None:
        _ = node_id
        now = time.perf_counter()
        self._node_failures_detected_total += 1
        self._last_failure_detected_at = _utc_iso()
        if affected_entry_ids:
            for eid in affected_entry_ids:
                self._degraded_since.setdefault(str(eid), now)

    def record_corruption(self, entry_id: UUID, block_id: UUID, reporter: str) -> None:
        _ = (block_id, reporter)
        now = time.perf_counter()
        self._corruptions_reported_total += 1
        self._last_failure_detected_at = _utc_iso()
        self._degraded_since.setdefault(str(entry_id), now)

    def record_dead_node_reregistration_forced(self, node_id: str) -> None:
        _ = node_id
        self._dead_node_reregistrations_forced_total += 1

    def record_replication(
        self,
        *,
        block_size_bytes: int,
        duration_sec: float,
        success: bool,
    ) -> None:
        now = time.perf_counter()
        safe_bytes = max(0, int(block_size_bytes))
        safe_duration = max(0.0001, float(duration_sec))

        if success:
            self._replicated_blocks_total += 1
            self._replicated_bytes_total += safe_bytes
            self._replicated_duration_sec_total += safe_duration
            self._block_replication_durations_sec.append(safe_duration)
            self._recent_replications.append((now, safe_bytes))
            self._last_recovery_completed_at = _utc_iso()
        else:
            self._failed_replications_total += 1

        self._prune_window(now)

    def record_entry_recovered(self, entry_id: UUID) -> float | None:
        key = str(entry_id)
        started = self._degraded_since.pop(key, None)
        if started is None:
            return None
        elapsed = max(0.0, time.perf_counter() - started)
        self._entry_recovery_total += 1
        self._entry_recovery_durations_sec.append(elapsed)
        self._last_recovery_completed_at = _utc_iso()
        return elapsed

    def snapshot(self) -> dict[str, Any]:
        now = time.perf_counter()
        self._prune_window(now)
        uptime_sec = max(0.0001, now - self._started_at)
        effective_window = min(uptime_sec, self._window_sec)

        recent_write_bytes = sum(size for _, size in self._recent_writes)
        recent_rep_bytes = sum(size for _, size in self._recent_replications)

        write_mb_per_sec_avg = (
            (self._committed_bytes_total / BYTES_PER_MB) / self._committed_duration_sec_total
            if self._committed_duration_sec_total > 0 and self._committed_bytes_total > 0
            else 0.0
        )
        replication_mb_per_sec_avg = (
            (self._replicated_bytes_total / BYTES_PER_MB) / self._replicated_duration_sec_total
            if self._replicated_duration_sec_total > 0 and self._replicated_bytes_total > 0
            else 0.0
        )

        by_route: dict[str, Any] = {}
        for route_key in sorted(self._route_counts):
            summary = _summarize_samples(
                self._route_latencies_ms[route_key],
                self._route_counts[route_key],
            )
            summary["error_count"] = self._route_errors.get(route_key, 0)
            by_route[route_key] = summary

        overall_latency = _summarize_samples(self._http_latencies_ms, self._http_requests_total)
        overall_latency["error_count"] = self._http_errors_total

        return {
            "uptime_sec": round(uptime_sec, 3),
            "collected_at": _utc_iso(),
            "latency_ms": {
                "overall": overall_latency,
                "file_write_e2e": _summarize_samples(
                    self._write_e2e_latencies_ms,
                    self._committed_files_total,
                ),
                "by_route": by_route,
            },
            "throughput": {
                "requests_total": self._http_requests_total,
                "requests_per_sec": round(self._http_requests_total / uptime_sec, 3),
                "recent_60s_requests_per_sec": round(len(self._recent_request_ts) / effective_window, 3),
                "committed_files_total": self._committed_files_total,
                "committed_blocks_total": self._committed_blocks_total,
                "committed_bytes_total": self._committed_bytes_total,
                "write_ops_per_sec": round(self._committed_files_total / uptime_sec, 3),
                "write_mb_per_sec_avg": round(write_mb_per_sec_avg, 3),
                "recent_60s_write_mb_per_sec": round(
                    (recent_write_bytes / BYTES_PER_MB) / effective_window,
                    3,
                ),
                "replicated_blocks_total": self._replicated_blocks_total,
                "replicated_bytes_total": self._replicated_bytes_total,
                "replication_mb_per_sec_avg": round(replication_mb_per_sec_avg, 3),
                "recent_60s_replication_mb_per_sec": round(
                    (recent_rep_bytes / BYTES_PER_MB) / effective_window,
                    3,
                ),
            },
            "recovery": {
                "node_failures_detected_total": self._node_failures_detected_total,
                "corruptions_reported_total": self._corruptions_reported_total,
                "dead_node_reregistrations_forced_total": self._dead_node_reregistrations_forced_total,
                "active_degraded_entries": len(self._degraded_since),
                "failed_replications_total": self._failed_replications_total,
                "last_failure_detected_at": self._last_failure_detected_at,
                "last_recovery_completed_at": self._last_recovery_completed_at,
                "block_replication_sec": _summarize_samples(
                    self._block_replication_durations_sec,
                    self._replicated_blocks_total,
                ),
                "entry_recovery_sec": _summarize_samples(
                    self._entry_recovery_durations_sec,
                    self._entry_recovery_total,
                ),
                "recovery_throughput_mb_per_sec": round(replication_mb_per_sec_avg, 3),
            },
        }


_METRICS = ControllerMetrics()


def get_metrics_collector() -> ControllerMetrics:
    """Retorna a instância singleton do coletor de métricas do Controlador."""
    return _METRICS

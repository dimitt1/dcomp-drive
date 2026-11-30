"""Funções puras (sem Docker/HTTP) para montar séries temporais e estatísticas por fase.

Usadas pelo experimento E9 (desempenho sob falha) em ``scripts/experiments_e7_e9.py``.
Um *evento* é uma tupla ``(t_rel_sec, ok, latency_ms)`` de uma leitura feita pela carga contínua.
"""

from __future__ import annotations

import math
import statistics
from typing import Any

PHASES = ("normal", "failure", "re_replication", "recovered")


def measured_time(t: float, warmup_sec: float) -> float | None:
    """Return elapsed time after warmup, or None for a sample to discard."""
    measured = t - warmup_sec
    return round(measured, 6) if measured >= 0 else None


def percentile(values: list[float], pct: float) -> float:
    """Percentil por posição (método do vizinho mais próximo, mesmo critério do LoadStats)."""
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return ordered[idx]


def phase_at(t: float, fault_t: float | None, detect_t: float | None, recovered_t: float | None) -> str:
    """Fase do experimento no instante ``t``: normal -> failure -> re_replication -> recovered."""
    if fault_t is None or t < fault_t:
        return "normal"
    if detect_t is None or t < detect_t:
        return "failure"
    if recovered_t is None or t < recovered_t:
        return "re_replication"
    return "recovered"


def bin_events(events: list[tuple[float, bool, float]], duration_sec: float, bin_sec: float = 1.0) -> list[dict[str, Any]]:
    """Agrupa eventos em janelas de ``bin_sec`` segundos (série temporal de vazão e latência)."""
    n_bins = max(1, math.ceil(duration_sec / bin_sec))
    buckets: list[list[tuple[bool, float]]] = [[] for _ in range(n_bins)]
    for t, ok, latency in events:
        idx = int(t // bin_sec)
        if 0 <= idx < n_bins:
            buckets[idx].append((ok, latency))
    rows = []
    for i, items in enumerate(buckets):
        lats = [lat for ok, lat in items if ok]
        rows.append(
            {
                "t_sec": round(i * bin_sec, 3),
                "ok_ops": sum(1 for ok, _ in items if ok),
                "fail_ops": sum(1 for ok, _ in items if not ok),
                "avg_latency_ms": round(statistics.fmean(lats), 2) if lats else 0.0,
                "p95_latency_ms": round(percentile(lats, 95), 2) if lats else 0.0,
            }
        )
    return rows


def merge_samples(rows: list[dict[str, Any]], samples: list[dict[str, Any]], bin_sec: float = 1.0) -> list[dict[str, Any]]:
    """Anexa a última amostra do cluster (``t_sec`` <= fim da janela) a cada linha da série."""
    ordered = sorted(samples, key=lambda s: s["t_sec"])
    merged = []
    pos = 0
    current: dict[str, Any] = {}
    for row in rows:
        end = row["t_sec"] + bin_sec
        while pos < len(ordered) and ordered[pos]["t_sec"] <= end:
            current = ordered[pos]
            pos += 1
        out = dict(row)
        for key in ("alive_nodes", "dead_nodes", "replicas_verified", "replicas_copying"):
            out[key] = current.get(key, "")
        merged.append(out)
    return merged


def label_phases(rows: list[dict[str, Any]], fault_t: float | None, detect_t: float | None, recovered_t: float | None, bin_sec: float = 1.0) -> list[dict[str, Any]]:
    for row in rows:
        row["phase"] = phase_at(row["t_sec"] + bin_sec / 2.0, fault_t, detect_t, recovered_t)
    return rows


def phase_stats(events: list[tuple[float, bool, float]], fault_t: float | None, detect_t: float | None, recovered_t: float | None, end_t: float) -> dict[str, dict[str, float | None]]:
    """Disponibilidade, vazão (ops/s) e latência por fase, a partir dos eventos brutos."""
    bounds = {
        "normal": (0.0, fault_t if fault_t is not None else end_t),
        "failure": (fault_t, detect_t),
        "re_replication": (detect_t, recovered_t),
        "recovered": (recovered_t, end_t),
    }
    result: dict[str, dict[str, float]] = {}
    for phase, (start, stop) in bounds.items():
        if start is None or stop is None or stop <= start:
            continue
        items = [(ok, lat) for t, ok, lat in events if start <= t < stop]
        ok_lats = [lat for ok, lat in items if ok]
        total = len(items)
        duration = stop - start
        result[phase] = {
            "duration_sec": round(duration, 3),
            "ops": total,
            "ok_ops": len(ok_lats),
            "fail_ops": total - len(ok_lats),
            "availability_pct": round(100.0 * len(ok_lats) / total, 3) if total else None,
            "throughput_ops_per_sec": round(len(ok_lats) / duration, 3) if total else None,
            "avg_latency_ms": round(statistics.fmean(ok_lats), 2) if ok_lats else None,
            "p95_latency_ms": round(percentile(ok_lats, 95), 2) if ok_lats else None,
        }
    return result

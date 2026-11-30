"""Testes das funções puras do experimento E9 (sem Docker nem rede)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from timeseries_utils import bin_events, label_phases, measured_time, merge_samples, percentile, phase_at, phase_stats


def test_measured_time_discards_warmup_and_rebases_clock():
    assert measured_time(4.999999, 5.0) is None
    assert measured_time(5.0, 5.0) == 0.0
    assert measured_time(7.25, 5.0) == 2.25


def test_phase_at_follows_timeline():
    assert phase_at(1, 10, 15, 30) == "normal"
    assert phase_at(10, 10, 15, 30) == "failure"
    assert phase_at(15, 10, 15, 30) == "re_replication"
    assert phase_at(30, 10, 15, 30) == "recovered"
    assert phase_at(12, 10, None, None) == "failure"


def test_percentile_and_empty():
    assert percentile([], 95) == 0.0
    assert percentile(list(range(1, 101)), 95) == 95


def test_bin_events_counts_and_latency():
    events = [(0.1, True, 10.0), (0.9, True, 30.0), (1.2, False, 500.0), (2.5, True, 20.0)]
    rows = bin_events(events, duration_sec=3.0)
    assert [r["ok_ops"] for r in rows] == [2, 0, 1]
    assert [r["fail_ops"] for r in rows] == [0, 1, 0]
    assert rows[0]["avg_latency_ms"] == 20.0


def test_merge_and_label():
    rows = bin_events([(0.5, True, 5.0)], duration_sec=4.0)
    samples = [{"t_sec": 0.4, "alive_nodes": 5, "dead_nodes": 0, "replicas_verified": 9, "replicas_copying": 0},
               {"t_sec": 2.1, "alive_nodes": 4, "dead_nodes": 1, "replicas_verified": 6, "replicas_copying": 1}]
    merged = label_phases(merge_samples(rows, samples), fault_t=2.0, detect_t=3.0, recovered_t=None)
    assert merged[0]["alive_nodes"] == 5 and merged[2]["dead_nodes"] == 1
    assert [r["phase"] for r in merged] == ["normal", "normal", "failure", "re_replication"]


def test_phase_stats_availability_and_throughput():
    events = [(1, True, 10.0), (2, True, 10.0), (11, False, 900.0), (12, True, 50.0), (21, True, 20.0)]
    stats = phase_stats(events, fault_t=10, detect_t=15, recovered_t=20, end_t=25)
    assert stats["normal"]["availability_pct"] == 100.0
    assert stats["failure"]["availability_pct"] == 50.0
    assert stats["failure"]["throughput_ops_per_sec"] == 0.2
    assert stats["recovered"]["ok_ops"] == 1
    assert "re_replication" in stats and stats["re_replication"]["ops"] == 0


def test_phase_stats_does_not_treat_missing_events_as_full_availability():
    stats = phase_stats([], fault_t=1, detect_t=2, recovered_t=3, end_t=4)
    assert stats["failure"]["ops"] == 0
    assert stats["failure"]["availability_pct"] is None
    assert stats["failure"]["throughput_ops_per_sec"] is None
    assert stats["failure"]["p95_latency_ms"] is None

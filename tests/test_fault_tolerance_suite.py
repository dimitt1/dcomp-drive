"""Testes unitários para o runner e agregação estatística (IC 95%) de Tolerância a Falhas."""

from __future__ import annotations

import json
from pathlib import Path

from scripts.fault_tolerance_suite import (
    LoadStats,
    RunResult,
    build_summary,
    disk_id_to_container_path,
    format_summary_markdown,
    parse_args,
    save_artifacts,
    summarize_ic95,
)


def test_summarize_ic95_statistics() -> None:
    empty = summarize_ic95([])
    assert empty["n"] == 0 and empty["mean"] == 0.0

    single = summarize_ic95([15.5])
    assert single["n"] == 1 and single["mean"] == 15.5 and single["ci95_margin"] == 0.0

    three = summarize_ic95([15.0, 16.0, 17.0])
    assert three["n"] == 3
    assert three["mean"] == 16.0
    assert three["std"] == 1.0
    # t_{0.975, 2} = 4.303 -> margin = 4.303 / sqrt(3) ≈ 2.4843
    assert abs(float(three["ci95_margin"]) - 2.4843) < 0.01
    assert float(three["ci95_low"]) < float(three["mean"]) < float(three["ci95_high"])


def test_load_stats_availability_and_latency() -> None:
    stats = LoadStats(
        total_ops=10,
        success_ops=9,
        failed_ops=1,
        latencies_ms=[10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0],
    )
    assert stats.availability_pct == 90.0
    assert stats.avg_latency_ms == 50.0
    assert stats.p95_latency_ms == 90.0


def test_build_summary_and_save_artifacts(tmp_path: Path) -> None:
    assert disk_id_to_container_path("node-1:disk-a") == "/data/disk_a"
    assert disk_id_to_container_path("node-2:disk-b") == "/data/disk_b"

    runs = [
        RunResult(
            scenario="single_node_crash",
            run_index=i,
            started_at="2026-11-28T16:00:00+00:00",
            fault_injected_at="2026-11-28T16:00:05+00:00",
            detected_at="2026-11-28T16:00:21+00:00",
            recovered_at="2026-11-28T16:00:24+00:00",
            detection_time_sec=15.0 + i * 0.5,
            recovery_time_sec=3.0 + i * 0.2,
            vulnerability_window_sec=18.0 + i * 0.7,
            replicated_bytes=2 * 1024 * 1024,
            recovery_throughput_mb_per_sec=0.6,
            availability_pct=99.5,
            load_total_ops=200,
            load_success_ops=199,
            load_failed_ops=1,
            load_avg_latency_ms=12.4,
            load_p95_latency_ms=25.0,
            files_verified=4,
            files_corrupted=0,
            integrity_ok=True,
        )
        for i in range(1, 4)
    ]

    summary = build_summary(runs)
    assert summary["single_node_crash"]["runs"] == 3
    assert summary["single_node_crash"]["integrity_all_passed"] is True

    md = format_summary_markdown(summary)
    assert "`single_node_crash`" in md
    assert "100% OK" in md

    out_dir = tmp_path / "ft_out"
    save_artifacts(out_dir, runs, compose_file=None, since_iso="2026-11-28T16:00:00+00:00")
    assert (out_dir / "raw_runs.json").exists()
    assert (out_dir / "raw_runs.csv").exists()
    assert (out_dir / "summary_ic95.json").exists()
    assert (out_dir / "summary_ic95.md").exists()

    loaded = json.loads((out_dir / "raw_runs.json").read_text(encoding="utf-8"))
    assert len(loaded) == 3

    parsed = parse_args(["--runs", "5", "--scenarios", "single_node_crash", "controller_restart"])
    assert parsed.runs == 5
    assert parsed.scenarios == ["single_node_crash", "controller_restart"]

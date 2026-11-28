"""Testes unitários (sem PostgreSQL) para métricas do Controlador e reconciliação no heartbeat."""

from __future__ import annotations

import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException
from starlette.responses import JSONResponse

from src.common.schemas import DiskReportItem, EntryStatus, NodeHeartbeatRequest, NodeStatus, ReplicaStatus
from src.controller.main import metrics_middleware
from src.controller.metrics import ControllerMetrics, get_metrics_collector
from src.controller.routes_cluster import get_metrics, node_heartbeat


def test_controller_metrics_latency_throughput_and_recovery() -> None:
    metrics = ControllerMetrics(max_samples=100, window_sec=60.0)

    for ms, status_code in [(10.0, 200), (20.0, 201), (30.0, 200), (40.0, 500)]:
        metrics.record_request("POST /files/allocate", ms, status_code)

    metrics.record_file_commit(size_bytes=4 * 1024 * 1024, blocks_count=1, duration_sec=0.5)

    entry_id = uuid4()
    block_id = uuid4()
    metrics.record_node_failure("node-1", {entry_id})
    metrics.record_corruption(entry_id, block_id, "scrubber")
    metrics.record_dead_node_reregistration_forced("node-1")

    snap_degraded = metrics.snapshot()
    assert snap_degraded["recovery"]["active_degraded_entries"] == 1
    assert snap_degraded["recovery"]["node_failures_detected_total"] == 1
    assert snap_degraded["recovery"]["corruptions_reported_total"] == 1
    assert snap_degraded["recovery"]["dead_node_reregistrations_forced_total"] == 1

    time.sleep(0.01)
    metrics.record_replication(block_size_bytes=2 * 1024 * 1024, duration_sec=0.25, success=True)
    metrics.record_replication(block_size_bytes=2 * 1024 * 1024, duration_sec=0.5, success=False)
    recovered_elapsed = metrics.record_entry_recovered(entry_id)
    assert recovered_elapsed is not None and recovered_elapsed >= 0.0

    snap = metrics.snapshot()
    assert snap["latency_ms"]["overall"]["count"] == 4
    assert snap["latency_ms"]["overall"]["error_count"] == 1
    assert snap["latency_ms"]["overall"]["avg"] == 25.0
    assert snap["latency_ms"]["overall"]["min"] == 10.0
    assert snap["latency_ms"]["overall"]["max"] == 40.0
    assert snap["latency_ms"]["overall"]["p50"] == 25.0
    assert snap["latency_ms"]["overall"]["p95"] >= 35.0
    assert snap["latency_ms"]["file_write_e2e"]["count"] == 1
    assert snap["latency_ms"]["file_write_e2e"]["avg"] == 500.0
    assert "POST /files/allocate" in snap["latency_ms"]["by_route"]

    assert snap["throughput"]["requests_total"] == 4
    assert snap["throughput"]["committed_files_total"] == 1
    assert snap["throughput"]["committed_blocks_total"] == 1
    assert snap["throughput"]["committed_bytes_total"] == 4 * 1024 * 1024
    assert snap["throughput"]["write_mb_per_sec_avg"] == 8.0
    assert snap["throughput"]["replicated_blocks_total"] == 1
    assert snap["throughput"]["replicated_bytes_total"] == 2 * 1024 * 1024
    assert snap["throughput"]["replication_mb_per_sec_avg"] == 8.0

    assert snap["recovery"]["active_degraded_entries"] == 0
    assert snap["recovery"]["failed_replications_total"] == 1
    assert snap["recovery"]["block_replication_sec"]["count"] == 1
    assert snap["recovery"]["block_replication_sec"]["avg"] == 0.25
    assert snap["recovery"]["entry_recovery_sec"]["count"] == 1
    assert snap["recovery"]["recovery_throughput_mb_per_sec"] == 8.0
    assert snap["recovery"]["last_failure_detected_at"] is not None
    assert snap["recovery"]["last_recovery_completed_at"] is not None

    metrics.reset()
    snap_reset = metrics.snapshot()
    assert snap_reset["throughput"]["requests_total"] == 0
    assert snap_reset["recovery"]["node_failures_detected_total"] == 0


class _FakeExecuteResult:
    def __init__(self, node):
        self._node = node

    def scalar_one_or_none(self):
        return self._node

    def scalars(self):
        return SimpleNamespace(all=lambda: [])


class _FakeSession:
    def __init__(self, node):
        self._node = node
        self.committed = False

    async def execute(self, _stmt):
        return _FakeExecuteResult(self._node)

    async def commit(self):
        self.committed = True


@pytest.mark.asyncio
async def test_dead_node_heartbeat_returns_404_and_preserves_dead_status() -> None:
    metrics = get_metrics_collector()
    metrics.reset()

    dead_node = SimpleNamespace(
        node_id="node-1",
        machine_id="machine-1",
        status=NodeStatus.DEAD.value,
        last_heartbeat=None,
        disks=[],
    )
    fake_db = _FakeSession(dead_node)
    req = NodeHeartbeatRequest(
        node_id="node-1",
        disks=[
            DiskReportItem(
                disk_id="node-1:disk-a",
                mount_path="/data/disk_a",
                total_bytes=1024,
                used_bytes=10,
                is_active=True,
            )
        ],
    )

    with pytest.raises(HTTPException) as exc_info:
        await node_heartbeat(req, db=fake_db)  # type: ignore[arg-type]

    assert exc_info.value.status_code == 404
    assert dead_node.status == NodeStatus.DEAD.value
    assert not fake_db.committed
    assert metrics.snapshot()["recovery"]["dead_node_reregistrations_forced_total"] == 1


@pytest.mark.asyncio
async def test_suspect_node_heartbeat_recovers_to_alive_without_reregistration() -> None:
    disk = SimpleNamespace(
        disk_id="node-2:disk-a",
        mount_path="/data/disk_a",
        total_bytes=1024,
        used_bytes=10,
        is_active=True,
    )
    suspect_node = SimpleNamespace(
        node_id="node-2",
        machine_id="machine-2",
        status=NodeStatus.SUSPECT.value,
        last_heartbeat=None,
        disks=[disk],
    )
    fake_db = _FakeSession(suspect_node)
    req = NodeHeartbeatRequest(
        node_id="node-2",
        disks=[
            DiskReportItem(
                disk_id="node-2:disk-a",
                mount_path="/data/disk_a",
                total_bytes=2048,
                used_bytes=128,
                is_active=True,
            )
        ],
    )

    resp = await node_heartbeat(req, db=fake_db)  # type: ignore[arg-type]
    assert resp["status"] == NodeStatus.ALIVE.value
    assert suspect_node.status == NodeStatus.ALIVE.value
    assert disk.total_bytes == 2048
    assert disk.used_bytes == 128
    assert fake_db.committed


@pytest.mark.asyncio
async def test_metrics_middleware_and_get_metrics_endpoint_schema() -> None:
    metrics = get_metrics_collector()
    metrics.reset()

    fake_request = SimpleNamespace(
        method="POST",
        scope={"route": SimpleNamespace(path="/files/allocate")},
        url=SimpleNamespace(path="/files/allocate"),
    )

    async def fake_call_next(_req):
        return JSONResponse({"ok": True}, status_code=201)

    response = await metrics_middleware(fake_request, fake_call_next)
    assert response.status_code == 201
    assert "X-Process-Time-Ms" in response.headers
    assert float(response.headers["X-Process-Time-Ms"]) >= 0.0

    class _FakeCountsSession:
        def __init__(self) -> None:
            self._calls = 0

        async def execute(self, _stmt):
            self._calls += 1
            if self._calls == 1:
                rows = [(ReplicaStatus.VERIFIED.value, 6)]
            elif self._calls == 2:
                rows = [(EntryStatus.HEALTHY.value, 2)]
            else:
                rows = [(NodeStatus.ALIVE.value, 5)]
            return SimpleNamespace(all=lambda: rows)

    payload = await get_metrics(db=_FakeCountsSession())  # type: ignore[arg-type]
    assert payload["nodes_by_status"][NodeStatus.ALIVE.value] == 5
    assert payload["replicas_by_status"][ReplicaStatus.VERIFIED.value] == 6
    assert payload["files_by_status"][EntryStatus.HEALTHY.value] == 2
    assert payload["latency_ms"]["overall"]["count"] == 1
    assert "POST /files/allocate" in payload["latency_ms"]["by_route"]
    assert payload["throughput"]["requests_total"] == 1
    assert "block_replication_sec" in payload["recovery"]
    assert "entry_recovery_sec" in payload["recovery"]
    assert "recovery_throughput_mb_per_sec" in payload["recovery"]


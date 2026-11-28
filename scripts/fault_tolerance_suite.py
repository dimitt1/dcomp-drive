"""Suíte automatizada de Testes de Tolerância a Falhas (Parte 2 — Bruno).

Implementa o protocolo de 5 passos exigido pela especificação:
  1. Gravar arquivos no cluster e registrar hashes SHA-256 originais.
  2. Manter carga contínua (com descarte de warmup) para medir disponibilidade e latência.
  3. Injetar a falha com timestamp UTC exato e coletar `docker stats` + `/metrics`.
  4. Observar detecção e re-replicação até restauração completa (`HEALTHY`), medindo:
     - Tempo de detecção (s)
     - Tempo de recuperação (s)
     - Janela de vulnerabilidade (s)
     - Vazão de re-replicação (MB/s)
     - Disponibilidade sob carga (%)
  5. Baixar todos os arquivos, comparar `sha256sum` (integridade 100%) e salvar
     artefatos brutos (JSON, CSV, logs Docker e resumo estatístico com média + IC 95%).

Uso típico (com o cluster Docker Compose ativo):
    python scripts/fault_tolerance_suite.py --runs 3 --scenarios all
    python scripts/fault_tolerance_suite.py --runs 3 --scenarios single_node_crash two_nodes_crash
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import json
import math
import os
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from src.client.transfer import ClientError, DriveClient

BYTES_PER_MB = 1024.0 * 1024.0

# Valores críticos bilaterais t_{0.975, df} para IC 95% (df = n - 1)
T_CRIT_95: dict[int, float] = {
    1: 12.706,
    2: 4.303,
    3: 3.182,
    4: 2.776,
    5: 2.571,
    6: 2.447,
    7: 2.365,
    8: 2.306,
    9: 2.262,
    10: 2.228,
    15: 2.131,
    20: 2.086,
    30: 2.042,
}

DEFAULT_NODE_URLS: dict[str, str] = {
    "node-1": "http://localhost:8001",
    "node-2": "http://localhost:8002",
    "node-3": "http://localhost:8003",
    "node-4": "http://localhost:8004",
    "node-5": "http://localhost:8005",
}

ALL_SCENARIOS: tuple[str, ...] = (
    "single_node_crash",
    "two_nodes_crash",
    "corruption_read",
    "corruption_scrub",
    "node_return_reconciliation",
    "controller_restart",
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def t_critical_95(df: int) -> float:
    """Retorna o valor crítico t-Student bilateral para 95% de confiança."""
    if df <= 0:
        return 0.0
    if df in T_CRIT_95:
        return T_CRIT_95[df]
    if df > 30:
        return 1.96
    keys = sorted(T_CRIT_95)
    for k in keys:
        if k >= df:
            return T_CRIT_95[k]
    return 1.96


def summarize_ic95(values: list[float]) -> dict[str, float | int]:
    """Calcula média, desvio-padrão amostral e intervalo de confiança de 95%."""
    n = len(values)
    if n == 0:
        return {
            "n": 0,
            "mean": 0.0,
            "std": 0.0,
            "ci95_margin": 0.0,
            "ci95_low": 0.0,
            "ci95_high": 0.0,
            "min": 0.0,
            "max": 0.0,
        }
    mean = statistics.fmean(values)
    if n == 1:
        return {
            "n": 1,
            "mean": round(mean, 4),
            "std": 0.0,
            "ci95_margin": 0.0,
            "ci95_low": round(mean, 4),
            "ci95_high": round(mean, 4),
            "min": round(values[0], 4),
            "max": round(values[0], 4),
        }
    std = statistics.stdev(values)
    margin = t_critical_95(n - 1) * (std / math.sqrt(n))
    return {
        "n": n,
        "mean": round(mean, 4),
        "std": round(std, 4),
        "ci95_margin": round(margin, 4),
        "ci95_low": round(mean - margin, 4),
        "ci95_high": round(mean + margin, 4),
        "min": round(min(values), 4),
        "max": round(max(values), 4),
    }


@dataclass
class LoadStats:
    total_ops: int = 0
    success_ops: int = 0
    failed_ops: int = 0
    warmup_discarded_ops: int = 0
    latencies_ms: list[float] = field(default_factory=list)

    @property
    def availability_pct(self) -> float:
        if self.total_ops == 0:
            return 100.0
        return round((self.success_ops / self.total_ops) * 100.0, 3)

    @property
    def avg_latency_ms(self) -> float:
        if not self.latencies_ms:
            return 0.0
        return round(statistics.fmean(self.latencies_ms), 3)

    @property
    def p95_latency_ms(self) -> float:
        if not self.latencies_ms:
            return 0.0
        ordered = sorted(self.latencies_ms)
        idx = min(len(ordered) - 1, math.ceil(0.95 * len(ordered)) - 1)
        return round(ordered[max(0, idx)], 3)


@dataclass
class RunResult:
    scenario: str
    run_index: int
    started_at: str
    fault_injected_at: str
    detected_at: str
    recovered_at: str
    detection_time_sec: float
    recovery_time_sec: float
    vulnerability_window_sec: float
    replicated_bytes: int
    recovery_throughput_mb_per_sec: float
    availability_pct: float
    load_total_ops: int
    load_success_ops: int
    load_failed_ops: int
    load_avg_latency_ms: float
    load_p95_latency_ms: float
    files_verified: int
    files_corrupted: int
    integrity_ok: bool
    obsolete_blocks_purged: bool | None = None
    notes: str = ""
    metrics_before: dict[str, Any] = field(default_factory=dict)
    metrics_after: dict[str, Any] = field(default_factory=dict)
    docker_stats_during: list[dict[str, Any]] = field(default_factory=list)


def run_docker_compose(
    args: list[str],
    *,
    compose_file: Path | None = None,
    check: bool = True,
    timeout: float = 60.0,
) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "compose"]
    if compose_file is not None:
        cmd.extend(["-f", str(compose_file)])
    cmd.extend(args)
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        check=check,
        timeout=timeout,
    )


def collect_docker_stats() -> list[dict[str, Any]]:
    """Coleta snapshot instantâneo de CPU/RAM/IO dos contêineres dcomp-*."""
    try:
        proc = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            capture_output=True,
            text=True,
            check=False,
            timeout=15.0,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    rows: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        name = str(item.get("Name", ""))
        if name.startswith("dcomp-"):
            rows.append(
                {
                    "timestamp": utc_now_iso(),
                    "name": name,
                    "cpu_perc": item.get("CPUPerc"),
                    "mem_usage": item.get("MemUsage"),
                    "mem_perc": item.get("MemPerc"),
                    "net_io": item.get("NetIO"),
                    "block_io": item.get("BlockIO"),
                }
            )
    return rows


def disk_id_to_container_path(disk_id: str) -> str:
    """Mapeia disk_id (ex: 'node-1:disk-a') para o diretório montado no contêiner."""
    if disk_id.endswith("disk-b"):
        return "/data/disk_b"
    return "/data/disk_a"


class FaultToleranceRunner:
    def __init__(
        self,
        *,
        controller_url: str,
        node_urls: dict[str, str],
        compose_file: Path | None,
        file_count: int,
        file_size_kb: int,
        replication_factor: int,
        warmup_sec: float,
        poll_interval_sec: float,
        timeout_sec: float,
        output_dir: Path,
    ) -> None:
        self.controller_url = controller_url.rstrip("/")
        self.node_urls = node_urls
        self.compose_file = compose_file
        self.file_count = file_count
        self.file_size_kb = file_size_kb
        self.replication_factor = replication_factor
        self.warmup_sec = warmup_sec
        self.poll_interval_sec = poll_interval_sec
        self.timeout_sec = timeout_sec
        self.output_dir = output_dir

    async def _get_json(self, http: httpx.AsyncClient, path: str) -> dict[str, Any]:
        resp = await http.get(f"{self.controller_url}{path}")
        resp.raise_for_status()
        return resp.json()

    async def _wait_cluster_healthy(
        self,
        http: httpx.AsyncClient,
        expected_alive: int = 5,
        timeout: float = 90.0,
    ) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                status_data = await self._get_json(http, "/cluster/status")
                alive = status_data.get("nodes_by_status", {}).get("ALIVE", 0)
                if alive >= expected_alive:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(1.0)
        raise TimeoutError(f"Cluster não atingiu {expected_alive} nós ALIVE dentro de {timeout}s.")

    async def _wait_files_healthy(
        self,
        http: httpx.AsyncClient,
        remote_paths: list[str],
        timeout: float | None = None,
    ) -> float:
        limit = timeout or self.timeout_sec
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline:
            all_healthy = True
            for rpath in remote_paths:
                try:
                    resp = await http.get(
                        f"{self.controller_url}/files/metadata",
                        params={"path": rpath, "include_all_replicas": "true"},
                    )
                    if resp.status_code != 200:
                        all_healthy = False
                        break
                    meta = resp.json()
                    if meta.get("status") != "HEALTHY":
                        all_healthy = False
                        break
                    for blk in meta.get("blocks", []):
                        alive_verified = [
                            r
                            for r in blk.get("replicas", [])
                            if r.get("status") == "VERIFIED" and r.get("node_status") == "ALIVE"
                        ]
                        if len(alive_verified) < meta.get("replication_target", self.replication_factor):
                            all_healthy = False
                            break
                    if not all_healthy:
                        break
                except httpx.HTTPError:
                    all_healthy = False
                    break
            if all_healthy:
                return time.perf_counter()
            await asyncio.sleep(self.poll_interval_sec)
        raise TimeoutError(f"Arquivos não retornaram a HEALTHY dentro de {limit}s.")

    async def _continuous_read_load(
        self,
        client: DriveClient,
        remote_paths: list[str],
        stop_event: asyncio.Event,
        warmup_until: float,
        work_dir: Path,
        stats: LoadStats,
    ) -> None:
        idx = 0
        while not stop_event.is_set():
            target = remote_paths[idx % len(remote_paths)]
            idx += 1
            dest = work_dir / f"load_{idx % 4}.bin"
            started = time.perf_counter()
            ok = False
            try:
                await client.get(target, dest)
                ok = True
            except (ClientError, httpx.HTTPError, OSError):
                ok = False
            elapsed_ms = (time.perf_counter() - started) * 1000.0

            if time.perf_counter() < warmup_until:
                stats.warmup_discarded_ops += 1
            else:
                stats.total_ops += 1
                if ok:
                    stats.success_ops += 1
                    stats.latencies_ms.append(elapsed_ms)
                else:
                    stats.failed_ops += 1
            await asyncio.sleep(0.1)

    async def _stage_dataset(
        self,
        client: DriveClient,
        base_remote_dir: str,
        local_dir: Path,
    ) -> dict[str, tuple[str, int]]:
        """Passo 1: gera massa de dados, grava no cluster e retorna {remote_path: (sha256, size_bytes)}."""
        dataset: dict[str, tuple[str, int]] = {}
        await client.mkdir(base_remote_dir, parents=True, replication_target=self.replication_factor)
        for i in range(self.file_count):
            local_file = local_dir / f"file_{i:03d}.bin"
            raw = os.urandom(self.file_size_kb * 1024)
            local_file.write_bytes(raw)
            digest = hashlib.sha256(raw).hexdigest()
            remote_path = f"{base_remote_dir}/file_{i:03d}.bin"
            await client.put(local_file, remote_path, replication_target=self.replication_factor)
            dataset[remote_path] = (digest, len(raw))
        return dataset

    async def _verify_dataset_integrity(
        self,
        client: DriveClient,
        dataset: dict[str, tuple[str, int]],
        download_dir: Path,
    ) -> tuple[int, int]:
        """Passo 5: baixa todos os arquivos e compara sha256sum com os hashes originais."""
        verified = 0
        corrupted = 0
        for idx, (remote_path, (expected_hash, _size)) in enumerate(dataset.items()):
            dest = download_dir / f"verify_{idx:03d}.bin"
            try:
                await client.get(remote_path, dest)
                actual_hash = sha256_file(dest)
                if actual_hash == expected_hash:
                    verified += 1
                else:
                    corrupted += 1
            except (ClientError, httpx.HTTPError, OSError):
                corrupted += 1
        return verified, corrupted

    async def _find_blocks_by_node(
        self,
        http: httpx.AsyncClient,
        remote_paths: list[str],
    ) -> dict[str, list[dict[str, Any]]]:
        """Mapeia node_id -> lista de {block_id, disk_id, size_bytes, path}."""
        mapping: dict[str, list[dict[str, Any]]] = {}
        for rpath in remote_paths:
            resp = await http.get(
                f"{self.controller_url}/files/metadata",
                params={"path": rpath, "include_all_replicas": "true"},
            )
            resp.raise_for_status()
            meta = resp.json()
            for blk in meta.get("blocks", []):
                for rep in blk.get("replicas", []):
                    if rep.get("status") == "VERIFIED" and rep.get("node_status") == "ALIVE":
                        mapping.setdefault(rep["node_id"], []).append(
                            {
                                "block_id": blk["block_id"],
                                "disk_id": rep["disk_id"],
                                "size_bytes": blk["size_bytes"],
                                "path": rpath,
                            }
                        )
        return mapping

    async def run_scenario(self, scenario: str, run_index: int) -> RunResult:
        started_iso = utc_now_iso()
        remote_dir = f"/ft_experiments/{scenario}/run_{run_index}"
        docker_stats_snapshots: list[dict[str, Any]] = []
        stopped_nodes: list[str] = []
        paused_nodes: list[str] = []

        with tempfile.TemporaryDirectory(prefix=f"dcomp_ft_{scenario}_") as tmp:
            tmp_path = Path(tmp)
            upload_dir = tmp_path / "upload"
            load_dir = tmp_path / "load"
            verify_dir = tmp_path / "verify"
            upload_dir.mkdir()
            load_dir.mkdir()
            verify_dir.mkdir()

            async with (
                httpx.AsyncClient(timeout=20.0, trust_env=False) as http,
                DriveClient(
                    controller_url=self.controller_url,
                    node_urls=self.node_urls,
                    timeout=30.0,
                ) as drive_client,
            ):
                await self._wait_cluster_healthy(http, expected_alive=5)

                # Passo 1: Gravar + registrar hashes SHA-256
                dataset = await self._stage_dataset(drive_client, remote_dir, upload_dir)
                remote_paths = list(dataset.keys())
                await self._wait_files_healthy(http, remote_paths)
                blocks_by_node = await self._find_blocks_by_node(http, remote_paths)
                ranked_nodes = sorted(
                    blocks_by_node.keys(),
                    key=lambda nid: len(blocks_by_node[nid]),
                    reverse=True,
                )
                metrics_before = await self._get_json(http, "/metrics")

                # Passo 2: Iniciar carga contínua com descarte de warmup
                load_stats = LoadStats()
                stop_load = asyncio.Event()
                warmup_until = time.perf_counter() + self.warmup_sec
                load_task = asyncio.create_task(
                    self._continuous_read_load(
                        drive_client,
                        remote_paths,
                        stop_load,
                        warmup_until,
                        load_dir,
                        load_stats,
                    )
                )
                await asyncio.sleep(self.warmup_sec + 1.0)

                obsolete_purged: bool | None = None
                notes = ""
                replicated_bytes_expected = 0

                try:
                    # Passo 3: Injetar falha com timestamp exato
                    t_fault = time.perf_counter()
                    fault_iso = utc_now_iso()
                    t_detect = t_fault
                    detect_iso = fault_iso
                    t_recovered = t_fault
                    recovered_iso = fault_iso

                    if scenario in ("single_node_crash", "two_nodes_crash"):
                        victims = ranked_nodes[:1] if scenario == "single_node_crash" else ranked_nodes[:2]
                        replicated_bytes_expected = sum(
                            b["size_bytes"] for v in victims for b in blocks_by_node.get(v, [])
                        )
                        notes = f"Stopped nodes: {', '.join(victims)}"
                        run_docker_compose(["stop", *victims], compose_file=self.compose_file)
                        stopped_nodes.extend(victims)
                        docker_stats_snapshots.extend(collect_docker_stats())

                        # Passo 4: Observar detecção (DEAD) e recuperação completa (HEALTHY)
                        deadline = time.monotonic() + self.timeout_sec
                        detected = False
                        while time.monotonic() < deadline:
                            st = await self._get_json(http, "/cluster/status")
                            node_states = {n["node_id"]: n["status"] for n in st.get("nodes", [])}
                            if all(node_states.get(v) == "DEAD" for v in victims):
                                t_detect = time.perf_counter()
                                detect_iso = utc_now_iso()
                                detected = True
                                break
                            await asyncio.sleep(self.poll_interval_sec)
                        if not detected:
                            raise TimeoutError(f"Nós {victims} não foram marcados como DEAD a tempo.")

                        docker_stats_snapshots.extend(collect_docker_stats())
                        t_recovered = await self._wait_files_healthy(http, remote_paths)
                        recovered_iso = utc_now_iso()

                    elif scenario in ("corruption_read", "corruption_scrub"):
                        victim_node = ranked_nodes[0]
                        victim_blk = blocks_by_node[victim_node][0]
                        replicated_bytes_expected = victim_blk["size_bytes"]
                        mount_dir = disk_id_to_container_path(victim_blk["disk_id"])
                        blk_file = f"{mount_dir}/{victim_blk['block_id']}.blk"
                        notes = (
                            f"Corrupted {victim_blk['block_id']} on {victim_node} ({victim_blk['disk_id']}); "
                            f"mode={scenario}"
                        )
                        before_corruptions = metrics_before.get("recovery", {}).get(
                            "corruptions_reported_total", 0
                        )
                        run_docker_compose(
                            ["exec", "-T", victim_node, "sh", "-c", f"printf 'CORRUPTED_BIT_ROT' > {blk_file}"],
                            compose_file=self.compose_file,
                        )
                        docker_stats_snapshots.extend(collect_docker_stats())

                        if scenario == "corruption_read":
                            # Força leitura do arquivo alvo para acionar detecção imediata + fallback
                            probe_dest = tmp_path / "corruption_probe.bin"
                            for _ in range(5):
                                await drive_client.get(victim_blk["path"], probe_dest)
                                m_now = await self._get_json(http, "/metrics")
                                if (
                                    m_now.get("recovery", {}).get("corruptions_reported_total", 0)
                                    > before_corruptions
                                ):
                                    break
                                await asyncio.sleep(0.5)

                        # Aguarda reporte de corrupção (via leitura ou via scrubbing periódico)
                        deadline = time.monotonic() + max(self.timeout_sec, 120.0)
                        detected = False
                        while time.monotonic() < deadline:
                            m_now = await self._get_json(http, "/metrics")
                            if (
                                m_now.get("recovery", {}).get("corruptions_reported_total", 0)
                                > before_corruptions
                            ):
                                t_detect = time.perf_counter()
                                detect_iso = utc_now_iso()
                                detected = True
                                break
                            await asyncio.sleep(self.poll_interval_sec)
                        if not detected:
                            raise TimeoutError("Corrupção não foi reportada ao controlador dentro do prazo.")

                        docker_stats_snapshots.extend(collect_docker_stats())
                        t_recovered = await self._wait_files_healthy(http, remote_paths)
                        recovered_iso = utc_now_iso()

                    elif scenario == "node_return_reconciliation":
                        victim_node = ranked_nodes[0]
                        victim_blocks = blocks_by_node[victim_node]
                        replicated_bytes_expected = sum(b["size_bytes"] for b in victim_blocks)
                        notes = f"Paused/unpaused {victim_node} without process restart"

                        # Pausa o container SEM reiniciar o processo -> heartbeat volta de DEAD sem restart!
                        run_docker_compose(["pause", victim_node], compose_file=self.compose_file)
                        paused_nodes.append(victim_node)
                        docker_stats_snapshots.extend(collect_docker_stats())

                        deadline = time.monotonic() + self.timeout_sec
                        detected = False
                        while time.monotonic() < deadline:
                            st = await self._get_json(http, "/cluster/status")
                            node_states = {n["node_id"]: n["status"] for n in st.get("nodes", [])}
                            if node_states.get(victim_node) == "DEAD":
                                t_detect = time.perf_counter()
                                detect_iso = utc_now_iso()
                                detected = True
                                break
                            await asyncio.sleep(self.poll_interval_sec)
                        if not detected:
                            raise TimeoutError(f"Nó pausado {victim_node} não ficou DEAD a tempo.")

                        t_recovered = await self._wait_files_healthy(http, remote_paths)
                        recovered_iso = utc_now_iso()

                        # Despausa (sem restart!) e verifica que 404 -> re-registro expurga blocos obsoletos do disco
                        run_docker_compose(["unpause", victim_node], compose_file=self.compose_file)
                        paused_nodes.remove(victim_node)
                        await self._wait_cluster_healthy(http, expected_alive=5)

                        # Aguarda até 15s pela remoção física dos blocos obsoletos em disco
                        purge_deadline = time.monotonic() + 15.0
                        obsolete_purged = False
                        while time.monotonic() < purge_deadline:
                            remaining = 0
                            for blk in victim_blocks:
                                mount_dir = disk_id_to_container_path(blk["disk_id"])
                                check_proc = run_docker_compose(
                                    [
                                        "exec",
                                        "-T",
                                        victim_node,
                                        "sh",
                                        "-c",
                                        f"test -f {mount_dir}/{blk['block_id']}.blk && echo EXISTS || echo GONE",
                                    ],
                                    compose_file=self.compose_file,
                                    check=False,
                                )
                                if "EXISTS" in check_proc.stdout:
                                    remaining += 1
                            if remaining == 0:
                                obsolete_purged = True
                                break
                            await asyncio.sleep(1.0)

                    elif scenario == "controller_restart":
                        notes = "Restarted controller container under continuous load"
                        run_docker_compose(["restart", "controller"], compose_file=self.compose_file)
                        t_detect = time.perf_counter()
                        detect_iso = utc_now_iso()
                        docker_stats_snapshots.extend(collect_docker_stats())

                        # Aguarda controlador voltar saudável e nós reconciliarem
                        await self._wait_cluster_healthy(http, expected_alive=5, timeout=self.timeout_sec)
                        t_recovered = await self._wait_files_healthy(http, remote_paths)
                        recovered_iso = utc_now_iso()
                    else:
                        raise ValueError(f"Cenário desconhecido: {scenario}")

                    metrics_after = await self._get_json(http, "/metrics")
                finally:
                    stop_load.set()
                    await load_task

                    # Passo 5: Baixar e validar integridade (sha256sum) antes de limpar
                    files_verified, files_corrupted = await self._verify_dataset_integrity(
                        drive_client, dataset, verify_dir
                    )

                    # Restaura nós parados/pausados para o próximo experimento
                    if paused_nodes:
                        run_docker_compose(["unpause", *paused_nodes], compose_file=self.compose_file, check=False)
                    if stopped_nodes:
                        run_docker_compose(["start", *stopped_nodes], compose_file=self.compose_file, check=False)
                    try:
                        await self._wait_cluster_healthy(http, expected_alive=5, timeout=60.0)
                        await drive_client.rm(remote_dir, recursive=True)
                    except Exception:
                        pass

        detection_sec = max(0.0, t_detect - t_fault)
        recovery_sec = max(0.0001, t_recovered - t_detect)
        vuln_sec = max(0.0, t_recovered - t_fault)

        # Usa bytes realmente re-replicados do /metrics quando disponível; senão usa estimativa dos blocos afetados
        delta_rep_bytes = max(
            0,
            metrics_after.get("throughput", {}).get("replicated_bytes_total", 0)
            - metrics_before.get("throughput", {}).get("replicated_bytes_total", 0),
        )
        effective_rep_bytes = delta_rep_bytes or replicated_bytes_expected
        recovery_mb_s = (
            (effective_rep_bytes / BYTES_PER_MB) / recovery_sec
            if effective_rep_bytes > 0 and recovery_sec > 0
            else 0.0
        )

        return RunResult(
            scenario=scenario,
            run_index=run_index,
            started_at=started_iso,
            fault_injected_at=fault_iso,
            detected_at=detect_iso,
            recovered_at=recovered_iso,
            detection_time_sec=round(detection_sec, 4),
            recovery_time_sec=round(recovery_sec, 4),
            vulnerability_window_sec=round(vuln_sec, 4),
            replicated_bytes=effective_rep_bytes,
            recovery_throughput_mb_per_sec=round(recovery_mb_s, 4),
            availability_pct=load_stats.availability_pct,
            load_total_ops=load_stats.total_ops,
            load_success_ops=load_stats.success_ops,
            load_failed_ops=load_stats.failed_ops,
            load_avg_latency_ms=load_stats.avg_latency_ms,
            load_p95_latency_ms=load_stats.p95_latency_ms,
            files_verified=files_verified,
            files_corrupted=files_corrupted,
            integrity_ok=(files_corrupted == 0 and files_verified == self.file_count),
            obsolete_blocks_purged=obsolete_purged,
            notes=notes,
            metrics_before=metrics_before,
            metrics_after=metrics_after,
            docker_stats_during=docker_stats_snapshots,
        )


def build_summary(results: list[RunResult]) -> dict[str, dict[str, Any]]:
    """Agrupa execuções por cenário e calcula média + IC 95% de cada métrica."""
    grouped: dict[str, list[RunResult]] = {}
    for res in results:
        grouped.setdefault(res.scenario, []).append(res)

    summary: dict[str, dict[str, Any]] = {}
    for scenario, items in grouped.items():
        summary[scenario] = {
            "runs": len(items),
            "integrity_all_passed": all(r.integrity_ok for r in items),
            "detection_time_sec": summarize_ic95([r.detection_time_sec for r in items]),
            "recovery_time_sec": summarize_ic95([r.recovery_time_sec for r in items]),
            "vulnerability_window_sec": summarize_ic95([r.vulnerability_window_sec for r in items]),
            "recovery_throughput_mb_per_sec": summarize_ic95(
                [r.recovery_throughput_mb_per_sec for r in items]
            ),
            "availability_pct": summarize_ic95([r.availability_pct for r in items]),
            "load_p95_latency_ms": summarize_ic95([r.load_p95_latency_ms for r in items]),
        }
    return summary


def format_summary_markdown(summary: dict[str, dict[str, Any]]) -> str:
    """Gera tabela Markdown com média ± IC 95% pronta para inclusão no relatório."""
    lines = [
        "# Resumo Estatístico — Testes de Tolerância a Falhas (IC 95%)",
        "",
        "| Cenário | Repetições | Integridade | Disponibilidade (%) | Detecção (s) | Recuperação (s) | Janela Vulnerabilidade (s) | Vazão Recup. (MB/s) |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for scenario, data in summary.items():
        def fmt(metric_key: str) -> str:
            m = data[metric_key]
            return f"{m['mean']:.3f} ± {m['ci95_margin']:.3f}"

        integrity_label = "100% OK" if data["integrity_all_passed"] else "FALHA"
        lines.append(
            f"| `{scenario}` | {data['runs']} | {integrity_label} | "
            f"{fmt('availability_pct')} | {fmt('detection_time_sec')} | "
            f"{fmt('recovery_time_sec')} | {fmt('vulnerability_window_sec')} | "
            f"{fmt('recovery_throughput_mb_per_sec')} |"
        )
    lines.append("")
    return "\n".join(lines)


def save_artifacts(output_dir: Path, results: list[RunResult], compose_file: Path | None, since_iso: str) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    logs_dir = output_dir / "logs"
    logs_dir.mkdir(exist_ok=True)

    # 1. Dados brutos JSON
    (output_dir / "raw_runs.json").write_text(
        json.dumps([asdict(r) for r in results], indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    # 2. Dados brutos CSV (sem colunas aninhadas)
    csv_fields = [
        "scenario",
        "run_index",
        "started_at",
        "fault_injected_at",
        "detected_at",
        "recovered_at",
        "detection_time_sec",
        "recovery_time_sec",
        "vulnerability_window_sec",
        "replicated_bytes",
        "recovery_throughput_mb_per_sec",
        "availability_pct",
        "load_total_ops",
        "load_success_ops",
        "load_failed_ops",
        "load_avg_latency_ms",
        "load_p95_latency_ms",
        "files_verified",
        "files_corrupted",
        "integrity_ok",
        "obsolete_blocks_purged",
        "notes",
    ]
    with (output_dir / "raw_runs.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=csv_fields)
        writer.writeheader()
        for item in results:
            row = asdict(item)
            writer.writerow({k: row[k] for k in csv_fields})

    # 3. Resumo estatístico (média + IC 95%)
    summary = build_summary(results)
    (output_dir / "summary_ic95.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    (output_dir / "summary_ic95.md").write_text(
        format_summary_markdown(summary),
        encoding="utf-8",
    )

    # 4. Logs do Docker Compose do período dos testes
    try:
        log_proc = run_docker_compose(
            ["logs", "--no-color", "--since", since_iso],
            compose_file=compose_file,
            check=False,
            timeout=60.0,
        )
        (logs_dir / "cluster_docker_compose.log").write_text(log_proc.stdout, encoding="utf-8")
    except (OSError, subprocess.SubprocessError):
        pass


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Executa o protocolo de 5 passos de Tolerância a Falhas do DComp Drive."
    )
    parser.add_argument(
        "--scenarios",
        nargs="+",
        default=["all"],
        choices=["all", *ALL_SCENARIOS],
        help="Cenários a executar (padrão: all).",
    )
    parser.add_argument("--runs", type=int, default=3, help="Repetições por cenário (recomendado: 3 a 5).")
    parser.add_argument("--controller-url", default="http://localhost:8000", help="URL do controlador.")
    parser.add_argument("--file-count", type=int, default=4, help="Quantidade de arquivos por execução.")
    parser.add_argument("--file-size-kb", type=int, default=512, help="Tamanho de cada arquivo em KiB.")
    parser.add_argument("--replicas", type=int, default=3, help="Fator de replicação N.")
    parser.add_argument("--warmup-sec", type=float, default=2.0, help="Tempo de warmup descartado (s).")
    parser.add_argument("--poll-interval-sec", type=float, default=0.5, help="Intervalo de polling (s).")
    parser.add_argument("--timeout-sec", type=float, default=120.0, help="Timeout por cenário (s).")
    parser.add_argument(
        "--compose-file",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "docker-compose.yml",
        help="Caminho para o docker-compose.yml.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "experiments" / "fault_tolerance",
        help="Diretório onde salvar dados brutos, logs e resumo IC 95%%.",
    )
    return parser.parse_args(argv)


async def async_main(args: argparse.Namespace) -> None:
    scenarios = list(ALL_SCENARIOS) if "all" in args.scenarios else list(args.scenarios)
    suite_started = utc_now_iso()
    runner = FaultToleranceRunner(
        controller_url=args.controller_url,
        node_urls=dict(DEFAULT_NODE_URLS),
        compose_file=args.compose_file,
        file_count=args.file_count,
        file_size_kb=args.file_size_kb,
        replication_factor=args.replicas,
        warmup_sec=args.warmup_sec,
        poll_interval_sec=args.poll_interval_sec,
        timeout_sec=args.timeout_sec,
        output_dir=args.output_dir,
    )

    results: list[RunResult] = []
    for scenario in scenarios:
        for run_idx in range(1, args.runs + 1):
            print(f"[FT] Executando cenário '{scenario}' (repetição {run_idx}/{args.runs})...")
            res = await runner.run_scenario(scenario, run_idx)
            results.append(res)
            print(
                f"     -> integridade={'OK' if res.integrity_ok else 'FALHA'} | "
                f"disp={res.availability_pct}% | detecção={res.detection_time_sec}s | "
                f"recup={res.recovery_time_sec}s | janela={res.vulnerability_window_sec}s | "
                f"vazão={res.recovery_throughput_mb_per_sec} MB/s"
            )

    save_artifacts(args.output_dir, results, args.compose_file, suite_started)
    print(f"\nArtefatos salvos em: {args.output_dir}")


if __name__ == "__main__":
    asyncio.run(async_main(parse_args()))

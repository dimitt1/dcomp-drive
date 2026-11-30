"""Experimentos E7 e E9 da Parte 2 (Sistemas Distribuídos - COMP0470).

E7 - Recuperação em escala: grava 1/5/10 GB (configurável) com N=3, derruba o nó que guarda mais
     dados e mede detecção, tempo de re-replicação e vazão de recuperação variando
     ``max_concurrent_replications`` (reinicia o controlador com a variável de ambiente
     MAX_CONCURRENT_REPLICATIONS a cada valor, via arquivo override do Docker Compose).
E9 - Desempenho sob falha: série temporal (normal -> falha -> detecção -> re-replicação -> recuperado)
     com carga contínua de leitura, contagem de réplicas por status e snapshots de ``docker stats``.

Cada combinação é repetida ``--runs`` vezes (recomendado 3 a 5) e resumida com média e IC 95%.
Os dados brutos (JSON/CSV), a série temporal do E9, gráficos (se houver matplotlib), logs do Docker
e os resumos em Markdown são salvos em ``experiments/e7_e9/<timestamp>/``.

Uso (com o cluster do docker-compose ativo, ``docker compose up -d --build``):
    python scripts/experiments_e7_e9.py --dry-run
    python scripts/experiments_e7_e9.py --experiments e9 --runs 3
    python scripts/experiments_e7_e9.py --experiments e7 --sizes-gb 1 5 10 --concurrency 1 2 4 8 --runs 3

ATENÇÃO ao disco: o E7 grava ``tamanho x N`` no cluster (10 GB com N=3 = 30 GB nos volumes do Docker).
Use ``--sizes-gb 0.25 0.5 1`` se o disco estiver apertado e documente a redução no relatório.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
import time
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

_SCRIPTS = Path(__file__).resolve().parent
_ROOT = _SCRIPTS.parent
for _p in (str(_ROOT), str(_SCRIPTS)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import fault_tolerance_suite as fts  # noqa: E402
from src.client.transfer import ClientError, DriveClient  # noqa: E402
from timeseries_utils import (  # noqa: E402
    bin_events,
    label_phases,
    merge_samples,
    measured_time,
    phase_stats,
)

MIB = 1024 * 1024
GIB = 1024 * MIB


# --------------------------------------------------------------------------------------
# Utilitários
# --------------------------------------------------------------------------------------
def compose(files: list[Path], args: list[str], *, check: bool = True, timeout: float = 300.0) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "compose"]
    for f in files:
        cmd.extend(["-f", str(f)])
    cmd.extend(args)
    return subprocess.run(cmd, capture_output=True, text=True, check=check, timeout=timeout)


def capture_host_stats() -> dict[str, Any]:
    """Capture host iostat when available; retain an explicit record when it is not."""
    executable = shutil.which("iostat")
    if not executable:
        return {"available": False, "reason": "iostat executable not found on host"}
    try:
        proc = subprocess.run([executable, "-dx", "1", "2"], capture_output=True, text=True, check=False, timeout=8)
        return {"available": proc.returncode == 0, "returncode": proc.returncode,
                "stdout": proc.stdout, "stderr": proc.stderr}
    except (OSError, subprocess.SubprocessError) as exc:
        return {"available": False, "reason": str(exc)}


def capture_top(files: list[Path]) -> list[dict[str, str]]:
    """Capture process lists from running Compose containers."""
    try:
        ps = compose(files, ["ps", "-q"], check=False, timeout=15)
    except (OSError, subprocess.SubprocessError) as exc:
        return [{"error": str(exc)}]
    rows = []
    for container_id in ps.stdout.splitlines():
        container_id = container_id.strip()
        if not container_id:
            continue
        try:
            top = subprocess.run(["docker", "top", container_id], capture_output=True, text=True, check=False, timeout=10)
            rows.append({"container_id": container_id, "returncode": str(top.returncode),
                         "stdout": top.stdout, "stderr": top.stderr})
        except (OSError, subprocess.SubprocessError) as exc:
            rows.append({"container_id": container_id, "error": str(exc)})
    return rows


async def capture_resources(files: list[Path]) -> dict[str, Any]:
    return {
        "timestamp": fts.utc_now_iso(),
        "docker_stats": await asyncio.to_thread(fts.collect_docker_stats),
        "docker_top": await asyncio.to_thread(capture_top, files),
        "host_iostat": await asyncio.to_thread(capture_host_stats),
    }


def write_random_file(path: Path, size_bytes: int) -> str:
    """Grava ``size_bytes`` de dados aleatórios e devolve o SHA-256 (sem blocos repetidos)."""
    digest = hashlib.sha256()
    remaining = size_bytes
    with path.open("wb") as handle:
        while remaining > 0:
            chunk = os.urandom(min(8 * MIB, remaining))
            handle.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
    return digest.hexdigest()


def sha256_of(path: Path) -> str:
    return fts.sha256_file(path)


async def node_status(runner: fts.FaultToleranceRunner, http: httpx.AsyncClient, node_id: str) -> str | None:
    st = await runner._get_json(http, "/cluster/status")
    return {n["node_id"]: n["status"] for n in st.get("nodes", [])}.get(node_id)


async def wait_dead(runner: fts.FaultToleranceRunner, http: httpx.AsyncClient, node_id: str, timeout: float, poll: float) -> float:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if await node_status(runner, http, node_id) == "DEAD":
                return time.perf_counter()
        except httpx.HTTPError:
            pass
        await asyncio.sleep(poll)
    raise TimeoutError(f"{node_id} não foi marcado como DEAD em {timeout}s.")


def pick_victim(blocks_by_node: dict[str, list[dict[str, Any]]]) -> tuple[str, int]:
    victim = max(blocks_by_node, key=lambda n: sum(b["size_bytes"] for b in blocks_by_node[n]))
    return victim, sum(b["size_bytes"] for b in blocks_by_node[victim])


async def stage_dataset(client: DriveClient, remote_dir: str, tmp: Path, count: int, file_bytes: int, replicas: int) -> dict[str, str]:
    """Grava ``count`` arquivos aleatórios e devolve {caminho_remoto: sha256}."""
    await client.mkdir(remote_dir, parents=True, replication_target=replicas)
    hashes: dict[str, str] = {}
    for i in range(count):
        local = tmp / f"f{i:05d}.bin"
        digest = await asyncio.to_thread(write_random_file, local, file_bytes)
        remote = f"{remote_dir}/f{i:05d}.bin"
        await client.put(local, remote, replication_target=replicas)
        hashes[remote] = digest
        local.unlink(missing_ok=True)
    return hashes


async def verify_sample(client: DriveClient, hashes: dict[str, str], tmp: Path, how_many: int) -> tuple[int, int]:
    ok = bad = 0
    for idx, remote in enumerate(list(hashes)[:how_many]):
        dest = tmp / f"verify_{idx}.bin"
        try:
            await client.get(remote, dest)
            if await asyncio.to_thread(sha256_of, dest) == hashes[remote]:
                ok += 1
            else:
                bad += 1
        except (ClientError, httpx.HTTPError, OSError):
            bad += 1
        dest.unlink(missing_ok=True)
    return ok, bad


async def restore_node(files: list[Path], runner: fts.FaultToleranceRunner, http: httpx.AsyncClient, victim: str | None) -> None:
    if victim is None:
        return
    await asyncio.to_thread(compose, files, ["start", victim], check=False)
    try:
        await runner._wait_cluster_healthy(http, expected_alive=5, timeout=150.0)
    except TimeoutError:
        print(f"     [aviso] {victim} não voltou a ALIVE a tempo; verifique o cluster antes da próxima rodada.")


# --------------------------------------------------------------------------------------
# E7 - Recuperação em escala
# --------------------------------------------------------------------------------------
async def run_e7(runner: fts.FaultToleranceRunner, args: argparse.Namespace, files: list[Path], size_gb: float, k: int, rep: int) -> dict[str, Any]:
    file_bytes = args.file_mb * MIB
    count = max(1, math.ceil(size_gb * GIB / file_bytes))
    remote_dir = f"/e7/s{size_gb}_c{k}_r{rep}_{int(time.time())}"
    started = fts.utc_now_iso()
    victim: str | None = None
    row: dict[str, Any] = {
        "experiment": "E7", "size_gb": size_gb, "max_concurrent_replications": k, "run_index": rep,
        "started_at": started, "files": count, "file_mb": args.file_mb, "replicas": args.replicas,
    }
    runner.timeout_sec = args.e7_timeout
    async with httpx.AsyncClient(timeout=30.0, trust_env=False) as http, DriveClient(
        controller_url=args.controller_url, node_urls=dict(fts.DEFAULT_NODE_URLS), concurrency=4, timeout=300.0
    ) as client:
        try:
            await runner._wait_cluster_healthy(http, expected_alive=5, timeout=150.0)
            with tempfile.TemporaryDirectory(prefix="dcomp_e7_") as tmp:
                hashes = await stage_dataset(client, remote_dir, Path(tmp), count, file_bytes, args.replicas)
                paths = list(hashes)
                await runner._wait_files_healthy(http, paths, timeout=args.e7_timeout)
                by_node = await runner._find_blocks_by_node(http, paths)
                victim, lost_bytes = pick_victim(by_node)
                row["victim"] = victim
                row["replicated_bytes"] = lost_bytes
                row["resource_capture_before_failure"] = await capture_resources(files)

                t_fault = time.perf_counter()
                row["fault_injected_at"] = fts.utc_now_iso()
                await asyncio.to_thread(compose, files, ["stop", victim])
                t_detect = await wait_dead(runner, http, victim, args.e7_timeout, args.poll)
                row["detected_at"] = fts.utc_now_iso()
                t_rec = await runner._wait_files_healthy(http, paths, timeout=args.e7_timeout)
                row["recovered_at"] = fts.utc_now_iso()
                row["resource_capture_after_recovery"] = await capture_resources(files)

                rerep = max(t_rec - t_detect, 1e-6)
                row["detection_time_sec"] = round(t_detect - t_fault, 3)
                row["rereplication_time_sec"] = round(rerep, 3)
                row["recovery_time_sec"] = round(t_rec - t_fault, 3)
                row["recovery_throughput_mb_per_sec"] = round(lost_bytes / MIB / rerep, 3)
                ok, bad = await verify_sample(client, hashes, Path(tmp), args.verify_files)
                row["files_verified"], row["files_corrupted"] = ok, bad
                row["integrity_ok"] = bad == 0
        finally:
            save_event_samples(out, rep, events)
            await restore_node(files, runner, http, victim)
            try:
                await client.rm(remote_dir, recursive=True)
            except (ClientError, httpx.HTTPError):
                row["cleanup_warning"] = f"não foi possível remover {remote_dir}"
    return row


# --------------------------------------------------------------------------------------
# E9 - Desempenho sob falha (série temporal)
# --------------------------------------------------------------------------------------
async def run_e9(runner: fts.FaultToleranceRunner, args: argparse.Namespace, files: list[Path], rep: int, out: Path) -> dict[str, Any]:
    file_bytes = args.e9_file_mb * MIB
    remote_dir = f"/e9/r{rep}_{int(time.time())}"
    victim: str | None = None
    row: dict[str, Any] = {"experiment": "E9", "run_index": rep, "started_at": fts.utc_now_iso(),
                           "files": args.e9_files, "file_mb": args.e9_file_mb, "replicas": args.replicas}
    runner.timeout_sec = args.e9_timeout
    events: list[tuple[float, bool, float]] = []
    samples: list[dict[str, Any]] = []
    docker_rows: list[dict[str, Any]] = []
    async with httpx.AsyncClient(timeout=30.0, trust_env=False) as http, DriveClient(
        controller_url=args.controller_url, node_urls=dict(fts.DEFAULT_NODE_URLS), concurrency=4, timeout=120.0
    ) as client:
        try:
            await runner._wait_cluster_healthy(http, expected_alive=5, timeout=150.0)
            with tempfile.TemporaryDirectory(prefix="dcomp_e9_") as tmpname:
                tmp = Path(tmpname)
                hashes = await stage_dataset(client, remote_dir, tmp, args.e9_files, file_bytes, args.replicas)
                paths = list(hashes)
                await runner._wait_files_healthy(http, paths, timeout=args.e9_timeout)
                by_node = await runner._find_blocks_by_node(http, paths)
                victim, lost_bytes = pick_victim(by_node)
                row["victim"], row["replicated_bytes"] = victim, lost_bytes
                row["resource_capture_before_failure"] = await capture_resources(files)

                stop = asyncio.Event()
                t0 = time.perf_counter()
                warmup_until = args.e9_warmup_sec

                async def reader(idx: int) -> None:
                    n = 0
                    dest = tmp / f"reader_{idx}.bin"
                    while not stop.is_set():
                        target = paths[(n * 7 + idx) % len(paths)]
                        n += 1
                        started = time.perf_counter()
                        ok = False
                        try:
                            await asyncio.wait_for(client.get(target, dest), timeout=args.e9_read_timeout)
                            ok = True
                        except (ClientError, httpx.HTTPError, OSError, TimeoutError):
                            pass
                        elapsed = measured_time(started - t0, warmup_until)
                        if elapsed is not None:
                            events.append((elapsed, ok, (time.perf_counter() - started) * 1000.0))
                        await asyncio.sleep(0.05)

                async def sampler() -> None:
                    last_docker = -999.0
                    while not stop.is_set():
                        t = measured_time(time.perf_counter() - t0, warmup_until)
                        try:
                            if t is None:
                                await asyncio.sleep(1.0)
                                continue
                            st = await runner._get_json(http, "/cluster/status")
                            nodes = st.get("nodes", [])
                            rep_status = (await runner._get_json(http, "/metrics")).get("replicas_by_status", {})
                            samples.append({
                                "t_sec": round(t, 3),
                                "alive_nodes": sum(1 for n in nodes if n["status"] == "ALIVE"),
                                "dead_nodes": sum(1 for n in nodes if n["status"] == "DEAD"),
                                "replicas_verified": rep_status.get("VERIFIED", 0),
                                "replicas_copying": rep_status.get("COPYING", 0),
                            })
                        except (httpx.HTTPError, KeyError, ValueError):
                            pass
                        if t - last_docker >= 5.0:
                            last_docker = t
                            for item in await asyncio.to_thread(fts.collect_docker_stats):
                                docker_rows.append({"t_sec": round(t, 3), **item})
                        await asyncio.sleep(1.0)

                tasks = [asyncio.create_task(reader(i)) for i in range(args.e9_readers)]
                tasks.append(asyncio.create_task(sampler()))
                try:
                    await asyncio.sleep(args.e9_warmup_sec + args.e9_baseline_sec)
                    t_fault = time.perf_counter() - t0 - warmup_until
                    row["fault_injected_at"] = fts.utc_now_iso()
                    row["warmup_discarded_sec"] = args.e9_warmup_sec
                    await asyncio.to_thread(compose, files, ["stop", victim])
                    t_detect = await wait_dead(runner, http, victim, args.e9_timeout, args.poll) - t0 - warmup_until
                    row["detected_at"] = fts.utc_now_iso()
                    t_rec = await runner._wait_files_healthy(http, paths, timeout=args.e9_timeout) - t0 - warmup_until
                    row["recovered_at"] = fts.utc_now_iso()
                    row["resource_capture_after_recovery"] = await capture_resources(files)
                    await asyncio.sleep(args.e9_post_sec)  # fase recuperada
                finally:
                    stop.set()
                    await asyncio.gather(*tasks, return_exceptions=True)
                end_t = max(0.0, time.perf_counter() - t0 - warmup_until)

                rerep = max(t_rec - t_detect, 1e-6)
                row.update({
                    "detection_time_sec": round(t_detect - t_fault, 3),
                    "rereplication_time_sec": round(rerep, 3),
                    "recovery_time_sec": round(t_rec - t_fault, 3),
                    "recovery_throughput_mb_per_sec": round(lost_bytes / MIB / rerep, 3),
                    "fault_t": round(t_fault, 3), "detect_t": round(t_detect, 3), "recovered_t": round(t_rec, 3),
                    "duration_sec": round(end_t, 3),
                })
                phases = phase_stats(events, t_fault, t_detect, t_rec, end_t)
                row["phases"] = phases
                during = [phases[p] for p in ("failure", "re_replication") if p in phases]
                total_during = sum(p["ops"] for p in during)
                row["load_observed_all_failure_phases"] = all(
                    phases.get(phase, {}).get("ops", 0) > 0 for phase in ("failure", "re_replication")
                )
                row["availability_during_failure_pct"] = (
                    round(100.0 * sum(p["ok_ops"] for p in during) / total_during, 3)
                    if total_during and row["load_observed_all_failure_phases"] else None
                )
                row["throughput_normal_ops_s"] = phases.get("normal", {}).get("throughput_ops_per_sec")
                row["p95_normal_ms"] = phases.get("normal", {}).get("p95_latency_ms")
                row["p95_rereplication_ms"] = phases.get("re_replication", {}).get("p95_latency_ms")
                row["throughput_rereplication_ops_s"] = phases.get("re_replication", {}).get("throughput_ops_per_sec")

                ok, bad = await verify_sample(client, hashes, tmp, len(paths))
                row["files_verified"], row["files_corrupted"] = ok, bad
                row["integrity_ok"] = bad == 0

                series = label_phases(merge_samples(bin_events(events, end_t), samples), t_fault, t_detect, t_rec)
                save_timeseries(out, rep, series, docker_rows, (t_fault, t_detect, t_rec))
        finally:
            await restore_node(files, runner, http, victim)
            try:
                await client.rm(remote_dir, recursive=True)
            except (ClientError, httpx.HTTPError):
                row["cleanup_warning"] = f"não foi possível remover {remote_dir}"
    return row


def save_timeseries(out: Path, rep: int, series: list[dict[str, Any]], docker_rows: list[dict[str, Any]], marks: tuple[float, float, float]) -> None:
    fields = ["t_sec", "phase", "sample_ops", "ok_ops", "fail_ops", "avg_latency_ms", "p95_latency_ms",
              "alive_nodes", "dead_nodes", "replicas_verified", "replicas_copying"]
    with (out / f"e9_run{rep}_timeseries.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows({**{k: r.get(k, "") for k in fields}, "sample_ops": r.get("ok_ops", 0) + r.get("fail_ops", 0)} for r in series)
    if docker_rows:
        cols = sorted({k for r in docker_rows for k in r})
        with (out / f"e9_run{rep}_docker_stats.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=cols)
            writer.writeheader()
            writer.writerows(docker_rows)
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("     [info] matplotlib ausente: gráfico PNG do E9 não gerado (pip install matplotlib).")
        return
    t = [r["t_sec"] for r in series]
    fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(9, 8), sharex=True)
    ax1.plot(t, [r["ok_ops"] if r["ok_ops"] + r["fail_ops"] else float("nan") for r in series], label="leituras OK/s")
    ax1.plot(t, [r["fail_ops"] if r["ok_ops"] + r["fail_ops"] else float("nan") for r in series], label="falhas/s", color="tab:red")
    ax1.set_ylabel("ops/s")
    ax1.legend(loc="upper right")
    ax2.plot(t, [r["p95_latency_ms"] if r["ok_ops"] else float("nan") for r in series], color="tab:purple", label="P95")
    ax2.plot(t, [r["avg_latency_ms"] if r["ok_ops"] else float("nan") for r in series], color="tab:gray", label="média")
    ax2.set_ylabel("latência (ms)")
    ax2.legend(loc="upper right")
    ax3.plot([r["t_sec"] for r in series if r["replicas_verified"] != ""],
             [r["replicas_verified"] for r in series if r["replicas_verified"] != ""], label="réplicas VERIFIED")
    ax3.plot([r["t_sec"] for r in series if r["replicas_copying"] != ""],
             [r["replicas_copying"] for r in series if r["replicas_copying"] != ""], label="réplicas COPYING", color="tab:orange")
    ax3.set_ylabel("réplicas")
    ax3.set_xlabel("tempo (s)")
    ax3.legend(loc="upper right")
    for ax in (ax1, ax2, ax3):
        for mark, name in zip(marks, ("falha", "detecção", "recuperado")):
            ax.axvline(mark, linestyle="--", color="black", alpha=0.5)
            if ax is ax1:
                ax.text(mark, ax.get_ylim()[1], name, rotation=90, va="top", ha="right", fontsize=8)
    fig.suptitle(f"E9 - Desempenho sob falha (repetição {rep})")
    fig.tight_layout()
    fig.savefig(out / f"e9_run{rep}_timeseries.png", dpi=150)
    plt.close(fig)


def save_event_samples(out: Path, rep: int, events: list[tuple[float, bool, float]]) -> None:
    """Persist post-warmup read observations before one-second aggregation."""
    with (out / f"e9_run{rep}_events.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["t_sec", "ok", "latency_ms"])
        writer.writeheader()
        writer.writerows(
            {"t_sec": round(t, 6), "ok": ok, "latency_ms": round(latency, 3)}
            for t, ok, latency in sorted(events, key=lambda event: event[0])
        )


# --------------------------------------------------------------------------------------
# Resumo e artefatos
# --------------------------------------------------------------------------------------
def fmt(stat: dict[str, Any]) -> str:
    if stat.get("n", 0) == 0:
        return "N/D (sem amostras)"
    if stat.get("n", 0) < 3:
        return f"N/D (apenas {stat['n']} amostra(s); mínimo 3)"
    return f"{stat['mean']:.3f} ± {stat['ci95_margin']:.3f}"


def summarize(rows: list[dict[str, Any]], group_keys: tuple[str, ...], metrics: list[str]) -> list[dict[str, Any]]:
    groups: dict[tuple, list[dict[str, Any]]] = {}
    for r in rows:
        groups.setdefault(tuple(r.get(k) for k in group_keys), []).append(r)
    out = []
    for key, items in groups.items():
        entry: dict[str, Any] = dict(zip(group_keys, key))
        entry["runs"] = len(items)
        entry["integrity_all_passed"] = all(i.get("integrity_ok", False) for i in items)
        for m in metrics:
            entry[m] = fts.summarize_ic95([float(i[m]) for i in items if i.get(m) is not None])
        out.append(entry)
    return out


E7_METRICS = ["detection_time_sec", "rereplication_time_sec", "recovery_time_sec", "recovery_throughput_mb_per_sec"]
E9_METRICS = ["detection_time_sec", "rereplication_time_sec", "recovery_time_sec", "recovery_throughput_mb_per_sec",
              "availability_during_failure_pct", "throughput_normal_ops_s", "throughput_rereplication_ops_s",
              "p95_normal_ms", "p95_rereplication_ms"]


def save_all(out: Path, e7: list[dict[str, Any]], e9: list[dict[str, Any]]) -> None:
    md: list[str] = []
    if e7:
        (out / "e7_raw_runs.json").write_text(json.dumps(e7, indent=2, ensure_ascii=False), encoding="utf-8")
        measured_e7 = [r for r in e7 if not r.get("warmup_discarded", False)]
        s7 = summarize(measured_e7, ("size_gb", "max_concurrent_replications"), E7_METRICS)
        (out / "e7_summary_ic95.json").write_text(json.dumps(s7, indent=2, ensure_ascii=False), encoding="utf-8")
        md += ["# E7 - Recuperação em escala (média ± IC 95%)", "",
               "| Dados (GB) | max_concurrent_replications | Reps | Integridade | Detecção (s) | Re-replicação (s) | Recuperação total (s) | Vazão (MB/s) |",
               "| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |"]
        for e in sorted(s7, key=lambda x: (x["size_gb"], x["max_concurrent_replications"])):
            md.append(f"| {e['size_gb']} | {e['max_concurrent_replications']} | {e['runs']} | "
                      f"{'OK' if e['integrity_all_passed'] else 'FALHA'} | {fmt(e['detection_time_sec'])} | "
                      f"{fmt(e['rereplication_time_sec'])} | {fmt(e['recovery_time_sec'])} | "
                      f"{fmt(e['recovery_throughput_mb_per_sec'])} |")
        md += ["", "**Protocolo:** resultados preliminares; as rodadas registradas não descartaram uma execução de aquecimento. O script atualizado registra uma execução de aquecimento por valor de concorrência e a exclui das médias.", ""]
    if e9:
        slim = [{k: v for k, v in r.items() if k != "phases"} for r in e9]
        (out / "e9_raw_runs.json").write_text(json.dumps(e9, indent=2, ensure_ascii=False), encoding="utf-8")
        s9 = summarize(slim, ("experiment",), E9_METRICS)
        (out / "e9_summary_ic95.json").write_text(json.dumps(s9, indent=2, ensure_ascii=False), encoding="utf-8")
        e = s9[0]
        md += ["# E9 - Desempenho sob falha (média ± IC 95%)", "", f"Repetições: {e['runs']} | Integridade: "
               f"{'100% OK' if e['integrity_all_passed'] else 'FALHA'}", "", "| Métrica | Média ± IC 95% |", "| :--- | :---: |"]
        labels = {
            "detection_time_sec": "Tempo de detecção (s)", "rereplication_time_sec": "Tempo de re-replicação (s)",
            "recovery_time_sec": "Tempo de recuperação total (s)", "recovery_throughput_mb_per_sec": "Vazão de recuperação (MB/s)",
            "availability_during_failure_pct": "Disponibilidade durante falha+re-replicação (%)",
            "throughput_normal_ops_s": "Vazão de leitura normal (ops/s)",
            "throughput_rereplication_ops_s": "Vazão de leitura durante re-replicação (ops/s)",
            "p95_normal_ms": "Latência P95 normal (ms)", "p95_rereplication_ms": "Latência P95 durante re-replicação (ms)",
        }
        md += [f"| {labels[m]} | {fmt(e[m])} |" for m in E9_METRICS]
        incomplete = sum(1 for r in e9 if not r.get("load_observed_all_failure_phases", True))
        if incomplete:
            md += ["", f"**Cobertura:** {incomplete} de {len(e9)} repetições não tiveram operações observadas em todas as fases de falha e re-replicação. Disponibilidade e métricas da re-replicação aparecem como N/D quando restam menos de 3 amostras válidas."]
        md.append("")
    (out / "summary_e7_e9.md").write_text("\n".join(md), encoding="utf-8")


def print_plan(args: argparse.Namespace) -> None:
    print("Plano de execução (--dry-run):")
    if "e7" in args.experiments:
        total_gb = sum(s * args.replicas for s in args.sizes_gb) * len(args.concurrency) * args.runs
        total_runs = (len(args.sizes_gb) * args.runs + args.warmup_runs) * len(args.concurrency)
        total_gb = (sum(s * args.replicas * args.runs for s in args.sizes_gb) +
                    min(args.sizes_gb) * args.replicas * args.warmup_runs) * len(args.concurrency)
        print(f"  E7: tamanhos={args.sizes_gb} GB, max_concurrent_replications={args.concurrency}, runs={args.runs} + {args.warmup_runs} warmup(s), "
              f"N={args.replicas}, arquivos de {args.file_mb} MB")
        print(f"      execuções={total_runs}; gravação total estimada "
              f"~ {total_gb:.1f} GB (cada rodada apaga os dados ao terminar; pico por rodada ~ "
              f"{max(args.sizes_gb) * args.replicas:.1f} GB nos volumes)")
    if "e9" in args.experiments:
        print(f"  E9: runs={args.runs}, {args.e9_files} arquivos x {args.e9_file_mb} MB, N={args.replicas}, "
              f"{args.e9_readers} leitores, linha de base {args.e9_baseline_sec}s, pós-recuperação {args.e9_post_sec}s")
    print(f"  Saída: {args.output_dir}/<timestamp>/")


async def async_main(args: argparse.Namespace) -> None:
    if args.dry_run:
        print_plan(args)
        return
    out = args.output_dir / datetime.now().strftime("%Y%m%d_%H%M%S")
    out.mkdir(parents=True, exist_ok=True)
    since = fts.utc_now_iso()
    base = args.compose_file
    runner = fts.FaultToleranceRunner(
        controller_url=args.controller_url, node_urls=dict(fts.DEFAULT_NODE_URLS), compose_file=base,
        file_count=0, file_size_kb=0, replication_factor=args.replicas, warmup_sec=0.0,
        poll_interval_sec=args.poll, timeout_sec=args.e7_timeout, output_dir=out,
    )
    e7_rows: list[dict[str, Any]] = []
    e9_rows: list[dict[str, Any]] = []
    controller_changed = False
    print_plan(args)
    try:
        if "e7" in args.experiments:
            for k in args.concurrency:
                override = out / f"compose.e7_c{k}.override.yml"
                override.write_text(f"services:\n  controller:\n    environment:\n      - MAX_CONCURRENT_REPLICATIONS={k}\n", encoding="utf-8")
                files = [base, override]
                print(f"[E7] Reiniciando controlador com max_concurrent_replications={k}...")
                await asyncio.to_thread(compose, files, ["up", "-d", "--force-recreate", "--no-deps", "controller"])
                controller_changed = True
                async with httpx.AsyncClient(timeout=30.0, trust_env=False) as http:
                    await runner._wait_cluster_healthy(http, expected_alive=5, timeout=180.0)
                for warmup_idx in range(1, args.warmup_runs + 1):
                    warmup_size = min(args.sizes_gb)
                    print(f"[E7] aquecimento | {warmup_size} GB | max_concurrent={k} | rodada {warmup_idx}/{args.warmup_runs} (descartada)")
                    warmup_row = await run_e7(runner, args, files, warmup_size, k, -warmup_idx)
                    warmup_row["warmup_discarded"] = True
                    e7_rows.append(warmup_row)
                    save_all(out, e7_rows, e9_rows)
                for size in args.sizes_gb:
                    for rep in range(1, args.runs + 1):
                        print(f"[E7] {size} GB | max_concurrent={k} | repetição {rep}/{args.runs}")
                        row = await run_e7(runner, args, files, size, k, rep)
                        e7_rows.append(row)
                        print(f"     -> detecção={row.get('detection_time_sec')}s | re-replicação={row.get('rereplication_time_sec')}s | "
                              f"vazão={row.get('recovery_throughput_mb_per_sec')} MB/s | integridade={'OK' if row.get('integrity_ok') else 'FALHA'}")
                        save_all(out, e7_rows, e9_rows)
            print("[E7] Restaurando controlador com a configuração padrão...")
            await asyncio.to_thread(compose, [base], ["up", "-d", "--force-recreate", "--no-deps", "controller"])
            controller_changed = False
        if "e9" in args.experiments:
            async with httpx.AsyncClient(timeout=30.0, trust_env=False) as http:
                await runner._wait_cluster_healthy(http, expected_alive=5, timeout=180.0)
            for rep in range(1, args.runs + 1):
                print(f"[E9] Repetição {rep}/{args.runs}")
                row = await run_e9(runner, args, [base], rep, out)
                e9_rows.append(row)
                print(f"     -> detecção={row.get('detection_time_sec')}s | re-replicação={row.get('rereplication_time_sec')}s | "
                      f"disp. durante falha={row.get('availability_during_failure_pct')}% | integridade={'OK' if row.get('integrity_ok') else 'FALHA'}")
                save_all(out, e7_rows, e9_rows)
    finally:
        if controller_changed:
            await asyncio.to_thread(compose, [base], ["up", "-d", "--force-recreate", "--no-deps", "controller"], check=False)
        save_all(out, e7_rows, e9_rows)
        try:
            logs = await asyncio.to_thread(compose, [base], ["logs", "--no-color", "--since", since], check=False, timeout=120.0)
            (out / "cluster_docker_compose.log").write_text(logs.stdout, encoding="utf-8")
        except (OSError, subprocess.SubprocessError):
            pass
    print(f"\nArtefatos salvos em: {out}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Experimentos E7 (recuperação em escala) e E9 (desempenho sob falha).")
    p.add_argument("--experiments", nargs="+", choices=["e7", "e9"], default=["e7", "e9"])
    p.add_argument("--runs", type=int, default=3, help="Repetições por combinação (3 a 5).")
    p.add_argument("--controller-url", default="http://localhost:8000")
    p.add_argument("--replicas", type=int, default=3, help="Fator de replicação N.")
    p.add_argument("--poll", type=float, default=1.0, help="Intervalo de polling (s).")
    p.add_argument("--verify-files", type=int, default=2, help="E7: quantos arquivos baixar e comparar SHA-256.")
    p.add_argument("--dry-run", action="store_true", help="Só imprime o plano e a estimativa de disco.")
    p.add_argument("--sizes-gb", nargs="+", type=float, default=[1.0, 5.0, 10.0], help="E7: volumes de dados em GB.")
    p.add_argument("--concurrency", nargs="+", type=int, default=[1, 2, 4, 8], help="E7: valores de max_concurrent_replications.")
    p.add_argument("--file-mb", type=int, default=64, help="E7: tamanho de cada arquivo (MB).")
    p.add_argument("--e7-timeout", type=float, default=1800.0, help="E7: timeout por etapa (s).")
    p.add_argument("--warmup-runs", type=int, default=1, help="E7: execuções de aquecimento por valor de concorrência, excluídas do resumo.")
    p.add_argument("--e9-files", type=int, default=8)
    p.add_argument("--e9-file-mb", type=int, default=16)
    p.add_argument("--e9-readers", type=int, default=2, help="E9: leitores concorrentes da carga contínua.")
    p.add_argument("--e9-read-timeout", type=float, default=5.0, help="E9: limite por leitura para manter a amostragem responsiva sob falha.")
    p.add_argument("--e9-warmup-sec", type=float, default=5.0, help="E9: carga inicial descartada antes das medições.")
    p.add_argument("--e9-baseline-sec", type=float, default=20.0, help="E9: duração medida da fase normal após warmup.")
    p.add_argument("--e9-post-sec", type=float, default=15.0, help="E9: duração observada após a recuperação.")
    p.add_argument("--e9-timeout", type=float, default=300.0, help="E9: timeout por etapa (s).")
    p.add_argument("--compose-file", type=Path, default=_ROOT / "docker-compose.yml")
    p.add_argument("--output-dir", type=Path, default=_ROOT / "experiments" / "e7_e9")
    return p.parse_args(argv)


if __name__ == "__main__":
    asyncio.run(async_main(parse_args()))

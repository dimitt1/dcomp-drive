"""Experimentos E3 a E6 em um cluster dedicado do DComp Drive."""

import argparse
from datetime import datetime, timezone
import asyncio
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import time
from uuid import uuid4

import httpx

from experiments_e7_e9 import MIB, capture_host_stats, sha256_of, write_random_file
from fault_tolerance_suite import summarize_ic95
from src.client.chunker import prepare_file
from src.client.transfer import ClientError, DriveClient


def docker(*args):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True, timeout=90).stdout.strip()


def sample(container):
    # O valor de memory.current inclui cache do cgroup. Registramos também a medição do Docker.
    stats = json.loads(docker("stats", "--no-stream", "--format", "{{json .}}", container))
    memory = docker("exec", container, "sh", "-c",
                    "cat /sys/fs/cgroup/memory.current 2>/dev/null || cat /sys/fs/cgroup/memory/memory.usage_in_bytes")
    return {"cpu_pct": float(stats["CPUPerc"].rstrip("%")), "cgroup_bytes": int(memory),
            "docker_mem": stats["MemUsage"], "pids": stats["PIDs"], "io": stats["BlockIO"],
            "top": docker("top", container)}


async def restart_controller(client, container):
    antes = await client.cluster_status()
    nodes = {n["node_id"] for n in antes["nodes"] if n["status"] == "ALIVE"}
    if not nodes:
        raise RuntimeError("Nenhum nó ativo antes do reinício.")
    await asyncio.to_thread(docker, "stop", container)
    start = time.perf_counter()
    reinicio = datetime.now(timezone.utc)
    await asyncio.to_thread(docker, "start", container)
    while time.perf_counter() - start < 90:
        try:
            response = await client.http.get(client.controller_url + "/health", timeout=2)
            if response.is_success:
                startup = time.perf_counter() - start
                break
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.1)
    else:
        raise TimeoutError("Controlador indisponível após o reinício.")
    while time.perf_counter() - start < 120:
        try:
            cluster = await client.cluster_status()
            ready = {n["node_id"] for n in cluster["nodes"] if n["status"] == "ALIVE"
                     and n["last_heartbeat"] and datetime.fromisoformat(n["last_heartbeat"]) >= reinicio}
            if nodes <= ready:
                return startup
        except (ClientError, httpx.HTTPError):
            pass
        await asyncio.sleep(0.5)
    raise TimeoutError("Os nós não confirmaram heartbeat após o reinício.")


async def transfer(client, source, digest, path, output, replicas, encrypt):
    size = source.stat().st_size
    cpu = time.process_time()
    start = time.perf_counter()
    await client.put(source, path, replication_target=replicas, encrypt=encrypt)
    written = time.perf_counter() - start
    write_cpu = time.process_time() - cpu
    # W pode ser menor que N. O espaço só entra na amostra após completar N cópias.
    deadline = time.monotonic() + 180
    while True:
        meta = await client.stat(path)
        counts = [sum(r.status.value == "VERIFIED" for r in b.replicas) for b in meta.blocks]
        if counts and min(counts) == replicas:
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{path}: réplicas verificadas {counts}, esperado {replicas}")
        await asyncio.sleep(0.5)
    physical = sum(b.size_bytes * n for b, n in zip(meta.blocks, counts))
    start = time.perf_counter()
    cpu = time.process_time()
    await client.get(path, output)
    read = time.perf_counter() - start
    read_cpu = time.process_time() - cpu
    if sha256_of(output) != digest:
        raise ValueError(f"SHA-256 divergente após download de {path}")
    await client.rm(path)
    return {"write_s": written, "read_s": read, "write_mib_s": size / MIB / written,
            "read_mib_s": size / MIB / read, "replica_payload_bytes": physical,
            "client_write_cpu_s": write_cpu, "client_read_cpu_s": read_cpu}


def local_cost(path, settings, mode):
    cpu, clock = time.process_time(), time.perf_counter()
    if mode in ("leitura", "sha256"):
        digest = hashlib.sha256()
        with path.open("rb") as f:
            while block := f.read(settings.chunk_size_mb * MIB):
                if mode == "sha256":
                    digest.update(block)
    else:
        with prepare_file(path, settings, encrypt=(mode == "preparo_aes")):
            pass
    seconds = time.perf_counter() - clock
    return {"mib_s": path.stat().st_size / MIB / seconds, "cpu_s": time.process_time() - cpu}


async def metadata(client, args, root, source, record):
    folder = root + "/metadados"
    await client.mkdir(folder)
    previous = 0
    for count in args.counts:
        batches = range((count + 999) // 1000)
        for batch in range((previous + 999) // 1000, len(batches)):
            await client.mkdir(f"{folder}/lote-{batch}")
        for offset in range(previous, count, args.workers):
            await asyncio.gather(*(client.put(source, f"{folder}/lote-{i // 1000}/f{i}",
                                              replication_target=1, encrypt=False)
                                   for i in range(offset, min(offset + args.workers, count))))
        previous = count
        for rep in range(args.runs + 1):
            startup = await restart_controller(client, args.controller_container)
            start = time.perf_counter()
            listed = 0
            for batch in batches:
                listing = await client.ls(f"{folder}/lote-{batch}")
                listed += listing.total_items
            elapsed = time.perf_counter() - start
            if listed != count:
                raise ValueError(f"Listagem retornou {listed} de {count} arquivos.")
            last = f"{folder}/lote-{(count - 1) // 1000}/f{count - 1}"
            start = time.perf_counter()
            info = await client.stat(last)
            stat_time = time.perf_counter() - start
            digest = sha256_of(source)
            if info.file_hash != digest:
                raise ValueError("Metadados divergentes após reinício.")
            # Lê pela API uma amostra da massa, incluindo o último arquivo de cada escala.
            for i in sorted({0, count // 2, count - 1}):
                output = source.parent / "amostra-e4"
                await client.get(f"{folder}/lote-{i // 1000}/f{i}", output)
                if sha256_of(output) != digest:
                    raise ValueError("Conteúdo divergente após reinício.")
            await record("E4", str(count), rep, {"ls_s": elapsed, "stat_s": stat_time, "startup_s": startup,
                                                "arquivos_listados": listed})


async def run(args):
    args.out.mkdir(parents=True, exist_ok=False)
    run_id = uuid4().hex[:12]
    root = "/experimentos-" + run_id
    (args.out / "parametros.json").write_text(json.dumps({
        "id": run_id, "raiz": root, "commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=Path(__file__).resolve().parents[1], text=True).strip(),
        "inicio_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "repeticoes": args.runs, "warmup": 1, "contagens": args.counts,
        "url": args.url, "controller": args.controller_container, "experimentos": args.experiments,
        "iostat": capture_host_stats(), "preparo_e4": "SDK",
        "arquivos_por_diretorio_e4": 1000,
    }, indent=2), encoding="utf-8")
    groups = {}

    async def record(exp, condition, rep, measures):
        resources = await asyncio.to_thread(sample, args.controller_container)
        row = {"experimento": exp, "condicao": condition, "rep": rep, "warmup": rep == 0,
               "instante": time.time(), "medidas": measures, "controlador": resources}
        with (args.out / "bruto.jsonl").open("a", encoding="utf-8") as log:
            log.write(json.dumps(row) + "\n")
        if rep:
            group = groups.setdefault(exp + "/" + condition, {})
            for key, value in {**measures, "controlador_cgroup_bytes": resources["cgroup_bytes"]}.items():
                group.setdefault(key, []).append(value)
            summary = {case: {key: summarize_ic95(values) for key, values in metrics.items()}
                       for case, metrics in groups.items()}
            (args.out / "resumo.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    with tempfile.TemporaryDirectory() as temp:
        folder = Path(temp)
        urls = {f"node-{i}": f"{args.node_base}:{args.first_port + i - 1}" for i in range(1, 6)}
        async with DriveClient(controller_url=args.url, node_urls=urls, timeout=120) as c:
            await c.mkdir(root)
            files = {}
            def source(size):
                if size not in files:
                    path = folder / f"origem-{size}"
                    files[size] = path, write_random_file(path, size)
                return files[size]

            for exp in args.experiments:
                if exp == "E4":
                    await metadata(c, args, root, source(1024)[0], record)
                    continue
                if exp == "E3":
                    cases = [(s, 2, False) for s in (32 * 1024, 4 * MIB, 100 * MIB)]
                elif exp == "E5":
                    cases = [(4 * MIB, n, False) for n in range(1, 5)]
                else:
                    cases = [(10 * MIB, 2, enc) for enc in (False, True)]
                for rep in range(args.runs + 1):
                    for size, n, enc in cases[::1 if rep % 2 == 0 else -1]:
                        path, digest = source(size)
                        condition = f"{size}B-N{n}-aes{int(enc)}"
                        measures = await transfer(c, path, digest, root + "/carga", folder / "baixado", n, enc)
                        await record(exp, condition, rep, measures)
                    if exp == "E6":
                        costs = {m: local_cost(source(10 * MIB)[0], c.settings, m)
                                 for m in ("leitura", "sha256", "preparo", "preparo_aes")}
                        for mode, data in costs.items():
                            await record(exp, mode, rep, data)
                        await record(exp, "perda_pareada", rep, {
                            "hash_pct": 100 * (1 - costs["sha256"]["mib_s"] / costs["leitura"]["mib_s"]),
                            "aes_pct": 100 * (1 - costs["preparo_aes"]["mib_s"] / costs["preparo"]["mib_s"]),
                        })
            if "E4" not in args.experiments:
                await c.rm(root, recursive=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiments", choices=["E3", "E4", "E5", "E6"], nargs="+", default=["E3", "E5", "E6", "E4"])
    parser.add_argument("--runs", type=int, choices=[3, 4, 5], default=3)
    parser.add_argument("--counts", type=int, nargs="+", default=[1000, 10000, 100000])
    parser.add_argument("--workers", type=int, choices=range(1, 33), default=8)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--node-base", default="http://127.0.0.1")
    parser.add_argument("--first-port", type=int, default=8001)
    parser.add_argument("--controller-container", required=True, help="Controlador dedicado. E4 reinicia este contêiner.")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if sorted(set(args.counts)) != args.counts or min(args.counts) < 1:
        parser.error("As contagens devem ser inteiros positivos em ordem crescente.")
    asyncio.run(run(args))

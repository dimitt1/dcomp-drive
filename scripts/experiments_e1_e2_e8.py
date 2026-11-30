from __future__ import annotations
import argparse
import asyncio
import csv
import json
import math
import os
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import httpx
import uuid

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from src.client.transfer import ClientError, DriveClient

BYTES_PER_MB = 1024.0 * 1024.0
T_CRIT_95: dict[int, float] = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 10: 2.228}

ALL_NODE_URLS: dict[str, str] = {f"node-{i}": f"http://127.0.0.1:{8000 + i}" for i in range(1, 13)}


def resumo_ic95(valores: list[float]) -> dict[str, float]:
    n = len(valores)
    if n == 0:
        return {"n": 0, "media": 0.0, "desvio": 0.0, "ic95_meia_largura": 0.0}
    media = statistics.mean(valores)
    if n == 1:
        return {"n": 1, "media": round(media, 4), "desvio": 0.0, "ic95_meia_largura": 0.0}
    desvio = statistics.stdev(valores)
    t_val = T_CRIT_95.get(n - 1, 1.96)
    meia = t_val * (desvio / math.sqrt(n))
    return {
        "n": n,
        "media": round(media, 4),
        "desvio": round(desvio, 4),
        "ic95_meia_largura": round(meia, 4),
        "ic95_inf": round(media - meia, 4),
        "ic95_sup": round(media + meia, 4),
    }


def percentil(valores: list[float], p: float) -> float:
    if not valores:
        return 0.0
    ordenados = sorted(valores)
    idx = min(len(ordenados) - 1, max(0, int(math.ceil((p / 100.0) * len(ordenados))) - 1))
    return round(ordenados[idx], 4)


def compose_cmd(*args: str) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.scale.yml", *args]
    return subprocess.run(cmd, cwd=_REPO_ROOT, capture_output=True, text=True, check=False)


def coletar_docker_stats() -> list[dict[str, str]]:
    proc = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.NetIO}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    linhas = []
    for line in proc.stdout.strip().splitlines():
        partes = line.split("|")
        if len(partes) == 4 and partes[0].startswith("dcomp-"):
            linhas.append({"container": partes[0], "cpu": partes[1], "mem": partes[2], "net": partes[3]})
    return linhas


async def aguardar_nos_alive(controller_url: str, esperado: int, timeout_s: float = 90.0) -> float:
    inicio = time.perf_counter()
    alvos = {f"node-{i}" for i in range(1, esperado + 1)}
    async with httpx.AsyncClient(timeout=10.0) as http:
        while time.perf_counter() - inicio < timeout_s:
            try:
                resp = await http.get(f"{controller_url}/cluster/status")
                if resp.status_code == 200:
                    dados = resp.json()
                    vivos = {n.get("node_id") for n in dados.get("nodes", []) if n.get("status") == "ALIVE"}
                    if vivos == alvos:
                        return round(time.perf_counter() - inicio, 3)
            except Exception:
                pass
            await asyncio.sleep(1.0)
    raise TimeoutError(f"Cluster não atingiu exatamente {esperado} nós ALIVE ({sorted(alvos)}) em {timeout_s}s.")


async def aguardar_no_especifico_alive(controller_url: str, node_id: str, timeout_s: float = 90.0) -> float:
    inicio = time.perf_counter()
    async with httpx.AsyncClient(timeout=10.0) as http:
        while time.perf_counter() - inicio < timeout_s:
            try:
                resp = await http.get(f"{controller_url}/cluster/status")
                if resp.status_code == 200:
                    dados = resp.json()
                    vivos = {n.get("node_id") for n in dados.get("nodes", []) if n.get("status") == "ALIVE"}
                    if node_id in vivos:
                        return round(time.perf_counter() - inicio, 3)
            except Exception:
                pass
            await asyncio.sleep(0.5)
    raise TimeoutError(f"Nó '{node_id}' não ficou ALIVE em {timeout_s}s.")


async def coletar_metrics(controller_url: str, timeout_s: float = 30.0) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=timeout_s) as http:
        for tentativa in range(3):
            try:
                resp = await http.get(f"{controller_url}/metrics")
                if resp.status_code == 200:
                    return resp.json()
            except httpx.HTTPError as exc:
                print(f"[metrics] Tentativa {tentativa + 1}/3 falhou: {exc}")
            await asyncio.sleep(1.0)
    return {}


async def criar_arquivo_temp(path: Path, size_mb: int) -> None:
    bloco = os.urandom(1024 * 1024)
    with open(path, "wb") as f:
        for _ in range(size_mb):
            f.write(bloco)


async def executar_e1(controller_url: str, runs: int, file_mb: int, files_per_run: int) -> dict[str, Any]:
    """E1: Escalabilidade com 3, 5, 8 e 12 nós."""
    exec_id = uuid.uuid4().hex[:8]
    resultados_por_nos: dict[str, Any] = {}
    vazao_base_3_nos: float | None = None

    with tempfile.TemporaryDirectory(prefix="dcomp_e1_") as tmpdir:
        arquivo = Path(tmpdir) / f"payload_{file_mb}mb.bin"
        await criar_arquivo_temp(arquivo, file_mb)

        for n_nos in (3, 5, 8, 12):
            servicos_ativos = ["postgres", "controller"] + [f"node-{i}" for i in range(1, n_nos + 1)]
            servicos_parar = [f"node-{i}" for i in range(n_nos + 1, 13)]
            if servicos_parar:
                compose_cmd("stop", *servicos_parar)
            compose_cmd("up", "-d", *servicos_ativos)
            await aguardar_nos_alive(controller_url, n_nos, timeout_s=120.0)
            await asyncio.sleep(2.0)

            vazoes_run: list[float] = []
            latencias_media_run: list[float] = []
            latencias_p95_run: list[float] = []
            amostras_brutas: list[dict[str, Any]] = []

            # Warmup descartado
            for tentativa_w in range(3):
                try:
                    async with DriveClient(controller_url=controller_url, node_urls=ALL_NODE_URLS, timeout=120.0) as c_warm:
                        await c_warm.put(arquivo, f"/bench_e1/{exec_id}/warmup_{n_nos}_{tentativa_w}.bin")
                    break
                except ClientError:
                    if tentativa_w == 2:
                        raise
                    await asyncio.sleep(2.0)

            sem_e1 = asyncio.Semaphore(3)
            for r in range(1, runs + 1):
                lats_ms: list[float] = []
                t0 = time.perf_counter()

                async def _upload(idx: int) -> None:
                    async with sem_e1:
                        for tentativa in range(5):
                            async with DriveClient(controller_url=controller_url, node_urls=ALL_NODE_URLS, timeout=180.0) as cli:
                                ti = time.perf_counter()
                                caminho = f"/bench_e1/{exec_id}/n{n_nos}_r{r}_f{idx}_t{tentativa}.bin"
                                try:
                                    await cli.put(arquivo, caminho)
                                    lats_ms.append((time.perf_counter() - ti) * 1000.0)
                                    return
                                except ClientError as exc:
                                    print(f"[E1] Erro no upload {caminho} (tentativa {tentativa + 1}/5): {exc}")
                                    if tentativa == 4:
                                        raise
                                    await asyncio.sleep(1.5 * (tentativa + 1))

                await asyncio.gather(*(_upload(i) for i in range(files_per_run)))
                duracao_s = time.perf_counter() - t0
                total_mb = file_mb * files_per_run
                vazao = total_mb / duracao_s
                vazoes_run.append(vazao)
                latencias_media_run.append(statistics.mean(lats_ms))
                latencias_p95_run.append(percentil(lats_ms, 95))
                amostras_brutas.append(
                    {
                        "run": r,
                        "duracao_s": round(duracao_s, 3),
                        "vazao_mb_s": round(vazao, 3),
                        "latencia_media_ms": round(statistics.mean(lats_ms), 2),
                        "latencia_p95_ms": percentil(lats_ms, 95),
                        "docker_stats": coletar_docker_stats(),
                    }
                )

            resumo_vazao = resumo_ic95(vazoes_run)
            if n_nos == 3:
                vazao_base_3_nos = resumo_vazao["media"]
            speedup = round(resumo_vazao["media"] / vazao_base_3_nos, 3) if vazao_base_3_nos else 1.0
            eficiencia = round(speedup / (n_nos / 3.0), 3)

            resultados_por_nos[str(n_nos)] = {
                "nos": n_nos,
                "vazao_mb_s": resumo_vazao,
                "latencia_media_ms": resumo_ic95(latencias_media_run),
                "latencia_p95_ms": resumo_ic95(latencias_p95_run),
                "speedup_vs_3_nos": speedup,
                "eficiencia": eficiencia,
                "metrics_controller": await coletar_metrics(controller_url),
                "amostras": amostras_brutas,
            }

    return {"experimento": "E1", "file_mb": file_mb, "files_per_run": files_per_run, "resultados": resultados_por_nos}


async def executar_e2(controller_url: str, runs: int, file_mb: int) -> dict[str, Any]:
    """E2: Escalabilidade por clientes simultâneos (1, 2, 4, 8, 16, 32)."""
    compose_cmd("stop", *[f"node-{i}" for i in range(6, 13)])
    compose_cmd("up", "-d", "postgres", "controller", "node-1", "node-2", "node-3", "node-4", "node-5")
    await aguardar_nos_alive(controller_url, 5)

    resultados: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="dcomp_e2_") as tmpdir:
        arquivo = Path(tmpdir) / f"payload_{file_mb}mb.bin"
        await criar_arquivo_temp(arquivo, file_mb)

        # Warmup
        async with DriveClient(controller_url=controller_url, node_urls=ALL_NODE_URLS, timeout=120.0) as c_warm:
            await c_warm.put(arquivo, "/bench_e2/warmup.bin")

        for n_clientes in (1, 2, 4, 8, 16, 32):
            vazoes_run: list[float] = []
            lat_media_run: list[float] = []
            lat_p95_run: list[float] = []
            erros_total = 0

            for r in range(1, runs + 1):
                lats_ms: list[float] = []
                erros_run = 0

                async def _cliente(cid: int) -> None:
                    nonlocal erros_run
                    async with DriveClient(controller_url=controller_url, node_urls=ALL_NODE_URLS, timeout=120.0) as cli:
                        ti = time.perf_counter()
                        try:
                            await cli.put(arquivo, f"/bench_e2/c{n_clientes}_r{r}_u{cid}.bin")
                            lats_ms.append((time.perf_counter() - ti) * 1000.0)
                        except Exception:
                            erros_run += 1

                t0 = time.perf_counter()
                await asyncio.gather(*(_cliente(c) for c in range(n_clientes)))
                duracao_s = time.perf_counter() - t0
                erros_total += erros_run
                ok = len(lats_ms)
                vazoes_run.append((ok * file_mb) / duracao_s if duracao_s > 0 else 0.0)
                if lats_ms:
                    lat_media_run.append(statistics.mean(lats_ms))
                    lat_p95_run.append(percentil(lats_ms, 95))

            resultados[str(n_clientes)] = {
                "clientes": n_clientes,
                "vazao_mb_s": resumo_ic95(vazoes_run),
                "latencia_media_ms": resumo_ic95(lat_media_run),
                "latencia_p95_ms": resumo_ic95(lat_p95_run),
                "erros_total": erros_total,
                "docker_stats": coletar_docker_stats(),
            }

    return {"experimento": "E2", "file_mb": file_mb, "resultados": resultados}


async def executar_e8(controller_url: str, runs: int, file_mb: int) -> dict[str, Any]:
    """E8: Entrada de novo nó (node-6) sob carga contínua — tempo de descoberta e impacto na latência."""
    exec_id = uuid.uuid4().hex[:8]
    descobertas_s: list[float] = []
    lat_antes_ms: list[float] = []
    lat_durante_ms: list[float] = []
    lat_depois_ms: list[float] = []
    series: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory(prefix="dcomp_e8_") as tmpdir:
        arquivo = Path(tmpdir) / f"payload_{file_mb}mb.bin"
        await criar_arquivo_temp(arquivo, file_mb)

        for r in range(1, runs + 1):
            await asyncio.to_thread(compose_cmd, "stop", *[f"node-{i}" for i in range(6, 13)])
            await asyncio.to_thread(
                compose_cmd, "up", "-d", "postgres", "controller", "node-1", "node-2", "node-3", "node-4", "node-5"
            )
            await aguardar_nos_alive(controller_url, 5, timeout_s=120.0)

            fase = {"atual": "antes"}
            pontos: list[dict[str, Any]] = []
            parar = asyncio.Event()

            async def _carga_continua() -> None:
                idx = 0
                while not parar.is_set():
                    async with DriveClient(controller_url=controller_url, node_urls=ALL_NODE_URLS, timeout=60.0) as cli:
                        ti = time.perf_counter()
                        try:
                            await cli.put(arquivo, f"/bench_e8/{exec_id}/r{r}_op{idx}.bin")
                            lat = (time.perf_counter() - ti) * 1000.0
                            pontos.append({"t_utc": datetime.now(timezone.utc).isoformat(), "fase": fase["atual"], "lat_ms": round(lat, 2), "ok": True})
                        except Exception as exc:
                            pontos.append({"t_utc": datetime.now(timezone.utc).isoformat(), "fase": fase["atual"], "erro": str(exc), "ok": False})
                    idx += 1
                    await asyncio.sleep(0.3)

            tarefa_carga = asyncio.create_task(_carga_continua())
            await asyncio.sleep(6.0)  # fase "antes"

            fase["atual"] = "durante"
            t_join = time.perf_counter()
            await asyncio.to_thread(compose_cmd, "up", "-d", "node-6")
            tempo_descoberta = await aguardar_no_especifico_alive(controller_url, "node-6", timeout_s=90.0)
            descobertas_s.append(round(time.perf_counter() - t_join, 3))

            fase["atual"] = "depois"
            await asyncio.sleep(6.0)  # fase "depois"
            parar.set()
            await tarefa_carga

            a = [p["lat_ms"] for p in pontos if p["fase"] == "antes" and p.get("ok")]
            d = [p["lat_ms"] for p in pontos if p["fase"] == "durante" and p.get("ok")]
            p = [p["lat_ms"] for p in pontos if p["fase"] == "depois" and p.get("ok")]
            if a:
                lat_antes_ms.append(statistics.mean(a))
            if d:
                lat_durante_ms.append(statistics.mean(d))
            if p:
                lat_depois_ms.append(statistics.mean(p))
            series.append({"run": r, "tempo_descoberta_s": descobertas_s[-1], "tempo_api_s": tempo_descoberta, "pontos": pontos})

    return {
        "experimento": "E8",
        "file_mb": file_mb,
        "tempo_descoberta_s": resumo_ic95(descobertas_s),
        "latencia_antes_ms": resumo_ic95(lat_antes_ms),
        "latencia_durante_ms": resumo_ic95(lat_durante_ms),
        "latencia_depois_ms": resumo_ic95(lat_depois_ms),
        "series": series,
    }


def salvar_csv_resumo(out_dir: Path, tudo: dict[str, Any]) -> None:
    if "E1" in tudo:
        with open(out_dir / "e1_resumo.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["nos", "vazao_media_mb_s", "vazao_ic95", "lat_media_ms", "lat_p95_ms", "speedup", "eficiencia"])
            for item in tudo["E1"]["resultados"].values():
                w.writerow([
                    item["nos"],
                    item["vazao_mb_s"]["media"],
                    item["vazao_mb_s"]["ic95_meia_largura"],
                    item["latencia_media_ms"]["media"],
                    item["latencia_p95_ms"]["media"],
                    item["speedup_vs_3_nos"],
                    item["eficiencia"],
                ])
    if "E2" in tudo:
        with open(out_dir / "e2_resumo.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["clientes", "vazao_media_mb_s", "vazao_ic95", "lat_media_ms", "lat_p95_ms", "erros"])
            for item in tudo["E2"]["resultados"].values():
                w.writerow([
                    item["clientes"],
                    item["vazao_mb_s"]["media"],
                    item["vazao_mb_s"]["ic95_meia_largura"],
                    item["latencia_media_ms"]["media"],
                    item["latencia_p95_ms"]["media"],
                    item["erros_total"],
                ])


async def _main() -> None:
    parser = argparse.ArgumentParser(description="Executa experimentos E1, E2 e E8 do DComp Drive.")
    parser.add_argument("--controller-url", default="http://127.0.0.1:8000")
    parser.add_argument("--experiments", nargs="+", choices=["E1", "E2", "E8"], default=["E1", "E2", "E8"])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--file-mb", type=int, default=4)
    parser.add_argument("--e1-files-per-run", type=int, default=6)
    parser.add_argument("--output-dir", type=Path, default=Path("results/experiments_e1_e2_e8"))
    args = parser.parse_args()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    out_json = args.output_dir / "experiments_e1_e2_e8.json"
    tudo: dict[str, Any] = json.loads(out_json.read_text(encoding="utf-8")) if out_json.exists() else {}
    tudo["executado_em_utc"] = datetime.now(timezone.utc).isoformat()

    def _salvar_parcial() -> None:
        out_json.write_text(json.dumps(tudo, indent=2, ensure_ascii=False), encoding="utf-8")
        salvar_csv_resumo(args.output_dir, tudo)

    if "E1" in args.experiments:
        tudo["E1"] = await executar_e1(args.controller_url, args.runs, args.file_mb, args.e1_files_per_run)
        _salvar_parcial()
        print("[E1] Concluído e salvo.")
    if "E2" in args.experiments:
        tudo["E2"] = await executar_e2(args.controller_url, args.runs, args.file_mb)
        _salvar_parcial()
        print("[E2] Concluído e salvo.")
    if "E8" in args.experiments:
        tudo["E8"] = await executar_e8(args.controller_url, args.runs, args.file_mb)
        _salvar_parcial()
        print("[E8] Concluído e salvo.")

    print(f"Resultados salvos em {args.output_dir}")


if __name__ == "__main__":
    asyncio.run(_main())
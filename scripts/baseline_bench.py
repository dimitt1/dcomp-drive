from __future__ import annotations
import argparse
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _run(cmd: list[str], timeout: int = 120) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return proc.returncode, proc.stdout.strip(), proc.stderr.strip()
    except FileNotFoundError:
        return 127, "", f"Comando não encontrado: {cmd[0]}"
    except subprocess.TimeoutExpired:
        return 124, "", f"Timeout executando: {' '.join(cmd)}"


def coletar_ambiente() -> dict[str, Any]:
    _, docker_ver, _ = _run(["docker", "--version"])
    _, compose_ver, _ = _run(["docker", "compose", "version"])
    mem_bytes = None
    try:
        import psutil  # type: ignore
        mem_bytes = psutil.virtual_memory().total
    except Exception:
        pass

    return {
        "coletado_em_utc": datetime.now(timezone.utc).isoformat(),
        "sistema_operacional": platform.platform(),
        "arquitetura": platform.machine(),
        "processador": platform.processor() or "N/D",
        "cpus_logicas": os.cpu_count(),
        "ram_gb": round(mem_bytes / (1024**3), 2) if mem_bytes else "verificar_manualmente",
        "python": platform.python_version(),
        "docker": docker_ver or "N/D",
        "docker_compose": compose_ver or "N/D",
    }


def medir_disco_dd(runs: int, size_mb: int) -> dict[str, Any]:
    """Mede escrita/leitura sequencial em disco via `dd`."""
    leituras_mb_s: list[float] = []
    escritas_mb_s: list[float] = []
    logs_brutos: list[str] = []
    tem_dd = shutil.which("dd") is not None

    with tempfile.TemporaryDirectory(prefix="dcomp_dd_") as tmpdir:
        arquivo = Path(tmpdir) / "baseline_dd.bin"
        bloco = os.urandom(1024 * 1024)

        for i in range(runs):
            if tem_dd:
                t0 = time.perf_counter()
                rc, out, err = _run(
                    ["dd", "if=/dev/zero", f"of={arquivo}", "bs=1M", f"count={size_mb}", "conv=fdatasync"]
                )
                dt_w = time.perf_counter() - t0
                logs_brutos.append(f"[write run {i+1} rc={rc}] {err or out}")
                if rc == 0 and dt_w > 0:
                    escritas_mb_s.append(round(size_mb / dt_w, 2))
            else:
                t0 = time.perf_counter()
                with open(arquivo, "wb") as f:
                    for _ in range(size_mb):
                        f.write(bloco)
                    f.flush()
                    os.fsync(f.fileno())
                dt_w = time.perf_counter() - t0
                escritas_mb_s.append(round(size_mb / dt_w, 2))
                logs_brutos.append(f"[python-fsync write run {i+1}] {size_mb} MB em {dt_w:.3f}s")

            # Leitura sequencial
            t0 = time.perf_counter()
            lido = 0
            with open(arquivo, "rb") as f:
                while chunk := f.read(1024 * 1024):
                    lido += len(chunk)
            dt_r = time.perf_counter() - t0
            leituras_mb_s.append(round((lido / (1024 * 1024)) / dt_r, 2))

    return {
        "metodo": "dd" if tem_dd else "python_fsync_fallback",
        "tamanho_mb": size_mb,
        "escrita_mb_s": escritas_mb_s,
        "escrita_media_mb_s": round(statistics.mean(escritas_mb_s), 2) if escritas_mb_s else None,
        "leitura_mb_s": leituras_mb_s,
        "leitura_media_mb_s": round(statistics.mean(leituras_mb_s), 2) if leituras_mb_s else None,
        "logs_brutos": logs_brutos,
    }


def medir_ping(host: str = "127.0.0.1", count: int = 10) -> dict[str, Any]:
    flag = "-n" if platform.system().lower() == "windows" else "-c"
    rc, out, err = _run(["ping", flag, str(count), host], timeout=30)
    latencias = [float(m.replace(",", ".")) for m in re.findall(r"tempo[=<]([\d.,]+)\s*ms|time[=<]([\d.,]+)\s*ms", out) for m in m if m]
    return {
        "host": host,
        "count": count,
        "returncode": rc,
        "media_ms": round(statistics.mean(latencias), 3) if latencias else None,
        "saida_bruta": out or err,
    }


def medir_iperf3(tempo_s: int = 5) -> dict[str, Any]:
    """Tenta executar iperf3 local ou via Docker, registra saída bruta."""
    if shutil.which("iperf3"):
        srv = subprocess.Popen(["iperf3", "-s", "-1"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        time.sleep(0.8)
        rc, out, err = _run(["iperf3", "-c", "127.0.0.1", "-t", str(tempo_s), "-J"], timeout=tempo_s + 15)
        srv.wait(timeout=5)
        mbps = None
        if rc == 0:
            try:
                dados = json.loads(out)
                mbps = round(dados["end"]["sum_received"]["bits_per_second"] / 1e6, 2)
            except Exception:
                pass
        return {"metodo": "iperf3_local", "returncode": rc, "vazao_mbps": mbps, "saida_bruta": out[:1500] or err}

    return {
        "metodo": "iperf3_ausente",
        "returncode": 127,
        "vazao_mbps": None,
        "instrucao": "Instale iperf3 ou execute via Docker: docker run --rm networkstatic/iperf3 -s / -c <ip>",
    }


def gerar_markdown(resultado: dict[str, Any]) -> str:
    amb = resultado["ambiente"]
    disco = resultado["disco"]
    ping = resultado["ping"]
    iperf = resultado["iperf3"]
    return "\n".join(
        [
            "# Baseline de Hardware, Software e Rede — DComp Drive",
            "",
            "## Ambiente",
            "| Item | Valor |",
            "| :--- | :--- |",
            f"| SO | {amb['sistema_operacional']} |",
            f"| Arquitetura / CPU | {amb['arquitetura']} / {amb['processador']} ({amb['cpus_logicas']} threads) |",
            f"| RAM (GB) | {amb['ram_gb']} |",
            f"| Python | {amb['python']} |",
            f"| Docker | {amb['docker']} |",
            f"| Docker Compose | {amb['docker_compose']} |",
            "",
            "## Medições de Baseline",
            "| Métrica | Método | Resultado |",
            "| :--- | :--- | :--- |",
            f"| Escrita sequencial ({disco['tamanho_mb']} MB) | `{disco['metodo']}` | {disco['escrita_media_mb_s']} MB/s |",
            f"| Leitura sequencial ({disco['tamanho_mb']} MB) | `{disco['metodo']}` | {disco['leitura_media_mb_s']} MB/s |",
            f"| Latência loopback (`ping {ping['host']}`) | `ping` | {ping['media_ms']} ms |",
            f"| Vazão de rede (`iperf3`) | `{iperf['metodo']}` | {iperf['vazao_mbps']} Mbps |",
            "",
        ]
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Coleta ambiente e baseline (dd, ping, iperf3).")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--dd-mb", type=int, default=128)
    parser.add_argument("--output-dir", type=Path, default=Path("results/baseline"))
    args = parser.parse_args()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    resultado = {
        "ambiente": coletar_ambiente(),
        "disco": medir_disco_dd(args.runs, args.dd_mb),
        "ping": medir_ping(),
        "iperf3": medir_iperf3(),
    }

    (args.output_dir / "baseline.json").write_text(json.dumps(resultado, indent=2, ensure_ascii=False), encoding="utf-8")
    (args.output_dir / "baseline.md").write_text(gerar_markdown(resultado), encoding="utf-8")
    print(f"Baseline salvo em {args.output_dir / 'baseline.json'} e {args.output_dir / 'baseline.md'}")


if __name__ == "__main__":
    main()
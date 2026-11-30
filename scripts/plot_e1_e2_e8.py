"""Gera gráficos (IC 95%) em docs/figuras/ e tabelas LaTeX para Baseline, E1, E2 e E8.

Uso:
    python scripts/plot_e1_e2_e8.py
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt


def plot_e1(e1: dict[str, Any], fig_dir: Path) -> None:
    itens = sorted(e1["resultados"].values(), key=lambda x: x["nos"])
    nos = [x["nos"] for x in itens]
    vazoes = [x["vazao_mb_s"]["media"] for x in itens]
    errs = [x["vazao_mb_s"]["ic95_meia_largura"] for x in itens]
    speedups = [x["speedup_vs_3_nos"] for x in itens]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    ax1.errorbar(nos, vazoes, yerr=errs, marker="o", capsize=5, color="#0B4F6C", linewidth=2)
    ax1.set_title("E1: Vazão vs. Número de Nós (IC 95%)")
    ax1.set_xlabel("Número de Nós de Armazenamento")
    ax1.set_ylabel("Vazão (MB/s)")
    ax1.set_xticks(nos)
    ax1.grid(True, linestyle="--", alpha=0.4)

    ax2.plot(nos, speedups, marker="s", color="#2E7D32", linewidth=2, label="Speedup medido")
    ax2.plot(nos, [n / 3.0 for n in nos], linestyle="--", color="#888888", label="Speedup ideal (linear)")
    ax2.set_title("E1: Speedup Relativo (Base = 3 nós)")
    ax2.set_xlabel("Número de Nós de Armazenamento")
    ax2.set_ylabel("Speedup")
    ax2.set_xticks(nos)
    ax2.legend()
    ax2.grid(True, linestyle="--", alpha=0.4)

    fig.tight_layout()
    fig.savefig(fig_dir / "e1_escalabilidade_nos.png", dpi=150)
    plt.close(fig)


def plot_e2(e2: dict[str, Any], fig_dir: Path) -> None:
    itens = sorted(e2["resultados"].values(), key=lambda x: x["clientes"])
    clientes = [x["clientes"] for x in itens]
    vazoes = [x["vazao_mb_s"]["media"] for x in itens]
    vazao_err = [x["vazao_mb_s"]["ic95_meia_largura"] for x in itens]
    lat_med = [x["latencia_media_ms"]["media"] for x in itens]
    lat_p95 = [x["latencia_p95_ms"]["media"] for x in itens]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    ax1.errorbar(clientes, vazoes, yerr=vazao_err, marker="o", capsize=5, color="#0B4F6C", linewidth=2)
    ax1.set_title("E2: Vazão Agregada vs. Clientes (IC 95%)")
    ax1.set_xlabel("Clientes Simultâneos")
    ax1.set_ylabel("Vazão (MB/s)")
    ax1.set_xticks(clientes)
    ax1.grid(True, linestyle="--", alpha=0.4)

    ax2.plot(clientes, lat_med, marker="o", color="#1565C0", linewidth=2, label="Latência Média")
    ax2.plot(clientes, lat_p95, marker="^", color="#C62828", linewidth=2, label="Latência P95")
    ax2.set_title("E2: Latência Média e P95 (Ponto de Saturação)")
    ax2.set_xlabel("Clientes Simultâneos")
    ax2.set_ylabel("Latência (ms)")
    ax2.set_xticks(clientes)
    ax2.legend()
    ax2.grid(True, linestyle="--", alpha=0.4)

    fig.tight_layout()
    fig.savefig(fig_dir / "e2_clientes_saturacao.png", dpi=150)
    plt.close(fig)


def plot_e8(e8: dict[str, Any], fig_dir: Path) -> None:
    fases = ["Antes da entrada", "Durante entrada\n(node-6)", "Depois da entrada"]
    medias = [
        e8["latencia_antes_ms"]["media"],
        e8["latencia_durante_ms"]["media"],
        e8["latencia_depois_ms"]["media"],
    ]
    errs = [
        e8["latencia_antes_ms"]["ic95_meia_largura"],
        e8["latencia_durante_ms"]["ic95_meia_largura"],
        e8["latencia_depois_ms"]["ic95_meia_largura"],
    ]
    desc = e8["tempo_descoberta_s"]

    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    bars = ax.bar(fases, medias, yerr=errs, capsize=6, color=["#0B4F6C", "#E67E22", "#2E7D32"], alpha=0.9)
    ax.set_title(
        f"E8: Impacto na Latência na Entrada de Novo Nó\n"
        f"(Tempo de descoberta: {desc['media']:.2f} ± {desc['ic95_meia_largura']:.2f} s)"
    )
    ax.set_ylabel("Latência Média de Escrita (ms)")
    ax.grid(True, axis="y", linestyle="--", alpha=0.4)
    for b, m in zip(bars, medias):
        ax.text(b.get_x() + b.get_width() / 2, m, f"{m:.1f} ms", ha="center", va="bottom", fontsize=9)

    fig.tight_layout()
    fig.savefig(fig_dir / "e8_entrada_novo_no.png", dpi=150)
    plt.close(fig)


def gerar_latex(dados: dict[str, Any], baseline: dict[str, Any] | None) -> str:
    linhas = ["% Trecho gerado automaticamente por scripts/plot_e1_e2_e8.py", ""]
    if baseline:
        amb = baseline["ambiente"]
        disco = baseline["disco"]
        ping = baseline["ping"]
        iperf = baseline["iperf3"]
        linhas += [
            r"\subsection{Ambiente de Testes e Baseline}",
            rf"SO: \texttt{{{amb['sistema_operacional']}}}; CPU: {amb['cpus_logicas']} threads; "
            rf"RAM: {amb['ram_gb']}\,GB; Docker: \texttt{{{amb['docker']}}}. "
            rf"Baseline: escrita disco = {disco['escrita_media_mb_s']}\,MB/s, "
            rf"leitura disco = {disco['leitura_media_mb_s']}\,MB/s, "
            rf"ping loopback = {ping['media_ms']}\,ms, iperf3 = {iperf['vazao_mbps']}\,Mbps.",
            "",
        ]

    if "E1" in dados:
        linhas += [
            r"\subsection{E1 --- Escalabilidade por Número de Nós (3, 5, 8 e 12 nós)}",
            r"\begin{table}[!htbp]\centering\footnotesize",
            r"\begin{tabular}{c c c c c c}\toprule",
            r"\textbf{Nós} & \textbf{Vazão (MB/s)} & \textbf{Lat. Média (ms)} & \textbf{Lat. P95 (ms)} & \textbf{Speedup} & \textbf{Eficiência} \\\midrule",
        ]
        for item in sorted(dados["E1"]["resultados"].values(), key=lambda x: x["nos"]):
            v = item["vazao_mb_s"]
            lm = item["latencia_media_ms"]
            lp = item["latencia_p95_ms"]
            linhas.append(
                f"{item['nos']} & {v['media']:.2f} $\\pm$ {v['ic95_meia_largura']:.2f} & "
                f"{lm['media']:.1f} $\\pm$ {lm['ic95_meia_largura']:.1f} & "
                f"{lp['media']:.1f} $\\pm$ {lp['ic95_meia_largura']:.1f} & "
                f"{item['speedup_vs_3_nos']:.2f}x & {item['eficiencia']:.2f} \\\\"
            )
        linhas += [
            r"\bottomrule\end{tabular}",
            r"\caption{E1: Escalabilidade horizontal (média $\pm$ IC 95\%).}",
            r"\end{table}",
            r"\begin{figure}[!htbp]\centering\includegraphics[width=0.95\textwidth]{figuras/e1_escalabilidade_nos.png}\caption{E1: Vazão e Speedup.}\end{figure}",
            "",
        ]

    if "E2" in dados:
        linhas += [
            r"\subsection{E2 --- Escalabilidade por Clientes Simultâneos (1 a 32 clientes)}",
            r"\begin{table}[!htbp]\centering\footnotesize",
            r"\begin{tabular}{c c c c c}\toprule",
            r"\textbf{Clientes} & \textbf{Vazão (MB/s)} & \textbf{Lat. Média (ms)} & \textbf{Lat. P95 (ms)} & \textbf{Erros} \\\midrule",
        ]
        for item in sorted(dados["E2"]["resultados"].values(), key=lambda x: x["clientes"]):
            v = item["vazao_mb_s"]
            lm = item["latencia_media_ms"]
            lp = item["latencia_p95_ms"]
            linhas.append(
                f"{item['clientes']} & {v['media']:.2f} $\\pm$ {v['ic95_meia_largura']:.2f} & "
                f"{lm['media']:.1f} $\\pm$ {lm['ic95_meia_largura']:.1f} & "
                f"{lp['media']:.1f} $\\pm$ {lp['ic95_meia_largura']:.1f} & {item['erros_total']} \\\\"
            )
        linhas += [
            r"\bottomrule\end{tabular}",
            r"\caption{E2: Desempenho sob concorrência de clientes (média $\pm$ IC 95\%).}",
            r"\end{table}",
            r"\begin{figure}[!htbp]\centering\includegraphics[width=0.95\textwidth]{figuras/e2_clientes_saturacao.png}\caption{E2: Vazão, Latência e ponto de saturação.}\end{figure}",
            "",
        ]

    if "E8" in dados:
        e8 = dados["E8"]
        d = e8["tempo_descoberta_s"]
        a = e8["latencia_antes_ms"]
        du = e8["latencia_durante_ms"]
        dp = e8["latencia_depois_ms"]
        linhas += [
            r"\subsection{E8 --- Entrada de Novo Nó sob Carga}",
            rf"A entrada do \texttt{{node-6}} sob carga contínua foi descoberta pelo controlador em "
            rf"${d['media']:.2f} \pm {d['ic95_meia_largura']:.2f}$\,s. "
            rf"A latência média de escrita variou de ${a['media']:.1f} \pm {a['ic95_meia_largura']:.1f}$\,ms (antes) "
            rf"para ${du['media']:.1f} \pm {du['ic95_meia_largura']:.1f}$\,ms (durante) e "
            rf"${dp['media']:.1f} \pm {dp['ic95_meia_largura']:.1f}$\,ms (depois).",
            r"\begin{figure}[!htbp]\centering\includegraphics[width=0.8\textwidth]{figuras/e8_entrada_novo_no.png}\caption{E8: Impacto na latência durante a entrada de novo nó.}\end{figure}",
            "",
        ]
    return "\n".join(linhas)


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera gráficos (IC 95%) e tabelas LaTeX para Baseline, E1, E2 e E8.")
    parser.add_argument("--input-json", type=Path, default=Path("results/experiments_e1_e2_e8/experiments_e1_e2_e8.json"))
    parser.add_argument("--baseline-json", type=Path, default=Path("results/baseline/baseline.json"))
    parser.add_argument("--fig-dir", type=Path, default=Path("docs/figuras"))
    parser.add_argument("--out-tex", type=Path, default=Path("results/experiments_e1_e2_e8/secao_e1_e2_e8.tex"))
    args = parser.parse_args()

    dados = json.loads(args.input_json.read_text(encoding="utf-8"))
    baseline = json.loads(args.baseline_json.read_text(encoding="utf-8")) if args.baseline_json.exists() else None
    args.fig_dir.mkdir(parents=True, exist_ok=True)

    if "E1" in dados:
        plot_e1(dados["E1"], args.fig_dir)
    if "E2" in dados:
        plot_e2(dados["E2"], args.fig_dir)
    if "E8" in dados:
        plot_e8(dados["E8"], args.fig_dir)

    args.out_tex.parent.mkdir(parents=True, exist_ok=True)
    args.out_tex.write_text(gerar_latex(dados, baseline), encoding="utf-8")
    print(f"Gráficos salvos em {args.fig_dir} e snippet LaTeX em {args.out_tex}")


if __name__ == "__main__":
    main()

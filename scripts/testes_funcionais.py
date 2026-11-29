"""Executa os cenários RF1–RF12 e escreve uma matriz a partir do JUnit do pytest."""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
# Reutiliza os testes que já exercitam as rotas, a persistência e os nós.
CASES = [
    ("RF1", "Árvore e operações de arquivos", "Criar, listar e mover diretórios", "Árvore e caminhos atualizados", "controller_metadata", "directory_operations_and_move"),
    ("RF2", "Arquivo em múltiplos blocos", "Enviar, baixar e remover um arquivo multibloco", "Conteúdo reconstruído e blocos removidos", "client_integration", "all_operations_multiblock_and_physical_delete"),
    ("RF3", "Posicionamento e replicação", "Alocar blocos e confirmar réplicas em máquinas distintas", "Alocações únicas e quórum confirmado", "controller_metadata", "allocate_commit_and_non_repetition"),
    ("RF4", "Integridade SHA-256", "Corromper bloco e executar leitura e scrubbing", "Corrupção reportada e bloco excluído do inventário", "storage_node", "read_and_scrub_report_corruption_and_exclude_it_from_inventory"),
    ("RF5", "Detecção de falha e recuperação", "Envelhecer heartbeat e executar monitor", "Nó transita para DEAD e a fila prioriza recuperação", "controller_cluster_monitor", "failure_detection_suspect_dead_and_priority_re_replication"),
    ("RF6", "Reconciliação de nós", "Enviar heartbeat após DEAD e registrar novamente", "Inventário obsoleto identificado no retorno", "controller_cluster_monitor", "dead_node_heartbeat_forces_reregistration_and_expunges_obsolete_blocks"),
    ("RF7", "Drenagem planejada", "Drenar nó e acompanhar migração", "Réplicas movidas para nós elegíveis", "controller_cluster_monitor", "planned_drain_migration_and_node_reconciliation_on_return"),
    ("RF8", "Concorrência de escrita", "Disputar lease e expirar a reserva", "Escrita conflitante bloqueada até expiração", "controller_metadata", "concurrency_lease_conflict_and_expiration"),
    ("RF9", "Criptografia no cliente", "Transferir com AES-GCM e inspecionar requisições", "Chave e dados em claro protegidos", "client_integration", "encryption_configuration_and_key_never_leave_client"),
    ("RF10", "Persistência relacional", "Criar diretório e reabrir conexões ao PostgreSQL", "Metadados e fator N recuperados", "controller_metadata", "directory_persists_after_reopening_database"),
    ("RF11", "Observabilidade do cluster", "Consultar métricas após operações e recuperação", "Latência, vazão e recuperação presentes", "controller_cluster_monitor", "metrics_endpoint_reports_latency_throughput_and_recovery"),
    ("RF12", "Registro estruturado", "Executar ls em modo JSON e ler o log da CLI", "Eventos de início e conclusão com duração, stdout JSON válido", "client_cli", "cli_logs_are_structured_and_json_output_is_parseable"),
]


def main(out):
    if not os.environ.get("TEST_DATABASE_URL"):
        raise SystemExit("Defina TEST_DATABASE_URL para um PostgreSQL exclusivo. As fixtures recriam o schema.")
    out.mkdir(parents=True, exist_ok=True)
    xml = out / "funcionais.xml"
    ids = [f"tests/test_{module}.py::test_{name}" for _, _, _, _, module, name in CASES]
    result = subprocess.run([sys.executable, "-m", "pytest", "-q", "--junitxml", str(xml.resolve()), *ids], cwd=ROOT)
    evidence = ET.parse(xml).findall(".//testcase")
    lines = ["# Testes funcionais", "",
             "| ID | Objetivo | Passos | Resultado esperado | Resultado obtido | Estado | Evidência JUnit |",
             "| --- | --- | --- | --- | --- | --- | --- |"]
    for code, goal, steps, expected, module, name in CASES:
        tests = [t for t in evidence if t.get("classname", "").endswith("test_" + module)
                 and t.get("name", "").split("[")[0] == "test_" + name]
        issues = [c for t in tests for c in t if c.tag in ("failure", "error", "skipped")]
        passed = bool(tests) and not issues
        description = f"{len(tests)} caso(s) com todas as asserções satisfeitas" if passed else "Ver ocorrência no XML"
        status = "Aprovado" if passed else "Pendente/falhou"
        lines.append(f"| {code} | {goal} | {steps} | {expected} | {description} | {status} | `test_{name}` |")
    (out / "funcionais.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return result.returncode or int(any("Pendente/falhou" in line for line in lines))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    raise SystemExit(main(parser.parse_args().out))

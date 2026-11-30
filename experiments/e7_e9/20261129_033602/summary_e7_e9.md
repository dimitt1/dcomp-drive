# E7 - Recuperação em escala (média ± IC 95%)

| Dados (GB) | max_concurrent_replications | Reps | Integridade | Detecção (s) | Re-replicação (s) | Recuperação total (s) | Vazão (MB/s) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 0.25 | 1 | 3 | OK | 12.011 ± 0.427 | 299.747 ± 33.376 | 311.758 ± 33.499 | 0.796 ± 0.017 |
| 0.25 | 4 | 3 | OK | 15.342 ± 7.311 | 67.495 ± 25.880 | 82.837 ± 26.578 | 3.271 ± 0.297 |
| 0.25 | 8 | 3 | OK | 15.672 ± 8.219 | 36.816 ± 1.634 | 52.487 ± 7.180 | 6.410 ± 0.847 |
| 0.5 | 1 | 3 | OK | 17.416 ± 1.355 | 519.302 ± 68.895 | 536.718 ± 68.840 | 0.793 ± 0.004 |
| 0.5 | 4 | 3 | OK | 12.943 ± 0.142 | 128.586 ± 22.412 | 141.529 ± 22.550 | 3.195 ± 0.101 |
| 0.5 | 8 | 3 | OK | 17.408 ± 1.431 | 61.169 ± 13.765 | 78.577 ± 15.193 | 6.380 ± 0.289 |
| 1.0 | 1 | 3 | OK | 15.446 ± 7.355 | 1003.544 ± 103.675 | 1018.991 ± 102.146 | 0.790 ± 0.001 |
| 1.0 | 4 | 3 | OK | 15.752 ± 6.033 | 230.453 ± 7.607 | 246.204 ± 7.610 | 3.153 ± 0.051 |
| 1.0 | 8 | 3 | OK | 15.636 ± 8.159 | 127.687 ± 20.456 | 143.323 ± 13.885 | 6.215 ± 0.155 |

**Protocolo:** resultados preliminares; as rodadas registradas não descartaram uma execução de aquecimento. O script atualizado registra uma execução de aquecimento por valor de concorrência e a exclui das médias.

# E9 - Desempenho sob falha (média ± IC 95%)

Repetições: 3 | Integridade: 100% OK

| Métrica | Média ± IC 95% |
| :--- | :---: |
| Tempo de detecção (s) | 18.661 ± 5.832 |
| Tempo de re-replicação (s) | 36.051 ± 13.111 |
| Tempo de recuperação total (s) | 54.711 ± 14.423 |
| Vazão de recuperação (MB/s) | 3.214 ± 1.111 |
| Disponibilidade durante falha+re-replicação (%) | N/D (sem amostras) |
| Vazão de leitura normal (ops/s) | N/D (sem amostras) |
| Vazão de leitura durante re-replicação (ops/s) | N/D (sem amostras) |
| Latência P95 normal (ms) | N/D (sem amostras) |
| Latência P95 durante re-replicação (ms) | N/D (sem amostras) |

**Cobertura:** 3 de 3 repetições não tiveram operações observadas em todas as fases de falha e re-replicação. Disponibilidade e métricas da re-replicação aparecem como N/D quando restam menos de 3 amostras válidas.

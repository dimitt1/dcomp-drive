# Resumo Estatístico — Testes de Tolerância a Falhas (IC 95%)

| Cenário | Repetições | Integridade | Disponibilidade (%) | Detecção (s) | Recuperação (s) | Janela Vulnerabilidade (s) | Vazão Recup. (MB/s) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `single_node_crash` | 3 | 100% OK | 100.000 ± 0.000 | 11.930 ± 0.320 | 2.204 ± 0.214 | 14.134 ± 0.532 | 0.908 ± 0.086 |
| `two_nodes_crash` | 3 | 100% OK | 100.000 ± 0.000 | 15.379 ± 7.683 | 3.321 ± 4.719 | 18.700 ± 2.986 | 1.442 ± 1.552 |
| `corruption_read` | 3 | 100% OK | 100.000 ± 0.000 | 19.899 ± 74.774 | 1.970 ± 0.403 | 21.869 ± 75.160 | 0.255 ± 0.051 |
| `corruption_scrub` | 3 | 100% OK | 100.000 ± 0.000 | 2.859 ± 0.061 | 1.554 ± 0.054 | 4.413 ± 0.075 | 0.322 ± 0.011 |
| `node_return_reconciliation` | 3 | 100% OK | 100.000 ± 0.000 | 16.993 ± 0.594 | 0.249 ± 0.782 | 17.241 ± 0.211 | 20.961 ± 38.083 |
| `controller_restart` | 3 | 100% OK | 100.000 ± 0.000 | 1.417 ± 0.009 | 2.220 ± 0.106 | 3.636 ± 0.113 | 0.000 ± 0.000 |

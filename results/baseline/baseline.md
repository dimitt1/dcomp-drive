# Baseline de Hardware, Software e Rede — DComp Drive

## Ambiente
| Item | Valor |
| :--- | :--- |
| SO | Windows-11-10.0.26300-SP0 |
| Arquitetura / CPU | AMD64 / Intel64 Family 6 Model 186 Stepping 2, GenuineIntel (12 threads) |
| RAM (GB) | 7.71 |
| Python | 3.13.3 |
| Docker | Docker version 29.7.2, build a7dcaa6 |
| Docker Compose | Docker Compose version v5.3.1 |

## Medições de Baseline
| Métrica | Método | Resultado |
| :--- | :--- | :--- |
| Escrita sequencial (128 MB) | `python_fsync_fallback` | 1038.04 MB/s |
| Leitura sequencial (128 MB) | `python_fsync_fallback` | 1246.71 MB/s |
| Latência loopback (`ping 127.0.0.1`) | `ping` | 1.0 ms |
| Vazão de rede (`iperf3`) | `iperf3_ausente` | None Mbps |

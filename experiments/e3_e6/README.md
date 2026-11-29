# Escalabilidade e custo de transferência

O cluster de ensaio usou um controlador, PostgreSQL e cinco nós com dois discos cada. As medições de 29/11/2026 foram realizadas antes da tag de congelamento. A revisão da aplicação foi `46cf00b`. As condições e o horário de início estão nos arquivos `parametros.json`.

| Experimento | Condição | Escrita (MiB/s) | Leitura (MiB/s) | Payload replicado |
| --- | --- | ---: | ---: | ---: |
| E3 | 32 KiB, N=2 | 0,15 ± 0,09 | 0,29 ± 0,20 | 64 KiB |
| E3 | 4 MiB, N=2 | 9,00 ± 10,70 | 13,77 ± 13,47 | 8 MiB |
| E3 | 100 MiB, N=2 | 17,23 ± 8,58 | 18,58 ± 13,88 | 200 MiB |
| E5 | 4 MiB, N=1 | 13,68 ± 8,63 | 16,11 ± 5,77 | 4 MiB |
| E5 | 4 MiB, N=2 | 11,35 ± 1,91 | 15,25 ± 9,19 | 8 MiB |
| E5 | 4 MiB, N=3 | 5,33 ± 6,23 | 13,75 ± 11,10 | 12 MiB |
| E5 | 4 MiB, N=4 | 4,45 ± 6,31 | 11,19 ± 11,66 | 16 MiB |
| E6 | 10 MiB, N=2, sem AES | 13,55 ± 3,34 | 13,35 ± 19,31 | 20 MiB |
| E6 | 10 MiB, N=2, com AES | 10,51 ± 2,80 | 18,08 ± 5,55 | 20 MiB + 96 B |

A tabela apresenta média e margem do IC bilateral de 95% com t de Student, três repetições por condição e uma rodada de aquecimento descartada. Cada download foi confrontado com o SHA-256 da origem. O payload é a soma dos bytes dos blocos nas réplicas verificadas. Metadados e alocação do sistema de arquivos ficam fora dessa medida. Os intervalos amplos limitam conclusões sobre diferenças de vazão.

No E6, a perda pareada de vazão local do hash foi de 26,43% ± 29,23 pontos percentuais. A perda adicional do AES-GCM durante o preparo foi de 25,53% ± 11,69 pontos percentuais. A CPU média do cliente no preparo passou de 0,052 s para 0,078 s por arquivo. As amostras de CPU e memória do controlador, `docker top`, I/O e os resumos estão em [transferencias](transferencias/). O host não dispunha de `iostat`.

## E4

A primeira tentativa preparou 1.000 arquivos por importação em lote. Depois do reinício, o SDK falhou ao baixar a primeira amostra. O ensaio foi interrompido antes da primeira repetição válida. [Parâmetros da tentativa](metadados/parametros.json).

O roteiro entregue usa `DriveClient.put` para os arquivos de 1 KiB, com uma réplica e lotes de até mil entradas por diretório. O tempo de listagem soma as consultas a todos os lotes. O programa mede o tempo até a resposta de saúde do controlador e o tempo de `stat`, confirma a contagem e compara o SHA-256 de três downloads. A execução em 1.000, 10.000 e 100.000 arquivos com esse roteiro continua pendente.

## Reprodução

Execute na raiz do projeto, em cluster Docker dedicado. O E4 reinicia o controlador informado. Configure `ENCRYPTION_KEY` conforme o README do cliente para executar E6.

```sh
python scripts/dataset.py massa
python scripts/testes_funcionais.py --out resultados/funcionais
python scripts/experiments_e3_e6.py --experiments E3 E5 E6 --runs 3 --controller-container dcomp-controller --out resultados/transferencias
python scripts/experiments_e3_e6.py --experiments E4 --counts 1000 10000 100000 --runs 3 --controller-container dcomp-controller --out resultados/metadados
```

A matriz funcional exige `TEST_DATABASE_URL` apontando para um banco exclusivo de testes. Os testes recriam seu schema. As evidências estão em [funcionais.md](../funcionais/funcionais.md), [funcionais.xml](../funcionais/funcionais.xml) e [massa.json](../funcionais/massa.json).

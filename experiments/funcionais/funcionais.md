# Testes funcionais

| ID | Objetivo | Passos | Resultado esperado | Resultado obtido | Estado | Evidência JUnit |
| --- | --- | --- | --- | --- | --- | --- |
| RF1 | Árvore e operações de arquivos | Criar, listar e mover diretórios | Árvore e caminhos atualizados | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_directory_operations_and_move` |
| RF2 | Arquivo em múltiplos blocos | Enviar, baixar e remover um arquivo multibloco | Conteúdo reconstruído e blocos removidos | 2 caso(s) com todas as asserções satisfeitas | Aprovado | `test_all_operations_multiblock_and_physical_delete` |
| RF3 | Posicionamento e replicação | Alocar blocos e confirmar réplicas em máquinas distintas | Alocações únicas e quórum confirmado | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_allocate_commit_and_non_repetition` |
| RF4 | Integridade SHA-256 | Corromper bloco e executar leitura e scrubbing | Corrupção reportada e bloco excluído do inventário | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_read_and_scrub_report_corruption_and_exclude_it_from_inventory` |
| RF5 | Detecção de falha e recuperação | Envelhecer heartbeat e executar monitor | Nó transita para DEAD e a fila prioriza recuperação | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_failure_detection_suspect_dead_and_priority_re_replication` |
| RF6 | Reconciliação de nós | Enviar heartbeat após DEAD e registrar novamente | Inventário obsoleto identificado no retorno | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_dead_node_heartbeat_forces_reregistration_and_expunges_obsolete_blocks` |
| RF7 | Drenagem planejada | Drenar nó e acompanhar migração | Réplicas movidas para nós elegíveis | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_planned_drain_migration_and_node_reconciliation_on_return` |
| RF8 | Concorrência de escrita | Disputar lease e expirar a reserva | Escrita conflitante bloqueada até expiração | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_concurrency_lease_conflict_and_expiration` |
| RF9 | Criptografia no cliente | Transferir com AES-GCM e inspecionar requisições | Chave e dados em claro protegidos | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_encryption_configuration_and_key_never_leave_client` |
| RF10 | Persistência relacional | Criar diretório e reabrir conexões ao PostgreSQL | Metadados e fator N recuperados | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_directory_persists_after_reopening_database` |
| RF11 | Observabilidade do cluster | Consultar métricas após operações e recuperação | Latência, vazão e recuperação presentes | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_metrics_endpoint_reports_latency_throughput_and_recovery` |
| RF12 | Registro estruturado | Executar ls em modo JSON e ler o log da CLI | Eventos de início e conclusão com duração, stdout JSON válido | 1 caso(s) com todas as asserções satisfeitas | Aprovado | `test_cli_logs_are_structured_and_json_output_is_parseable` |

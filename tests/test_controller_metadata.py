"""Testes automatizados para Metadados, Persistência e Concorrência)."""

from __future__ import annotations

import hashlib
import os
from datetime import timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from src.common.config import get_settings
from src.common.schemas import EntryStatus
from src.controller.database import (
    close_db,
    configure_database,
    get_engine,
    get_session_factory,
    init_db,
)
from src.controller.main import app
from src.controller.models import Base, Entry, utc_now


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
async def client(monkeypatch):
    """Inicializa o schema no PostgreSQL (limpo por teste) e retorna o AsyncClient."""
    db_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql+asyncpg://dcomp:dcomp@localhost:5433/dcomp_drive",
    )
    monkeypatch.setenv("DATABASE_URL", db_url)
    get_settings.cache_clear()

    configure_database(db_url)
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await init_db()

    # Evita chamadas HTTP reais para Storage Nodes durante background tasks nos testes
    deleted_calls: list[tuple[str, str, str]] = []

    async def fake_delete_physical_replicas(replicas_to_delete):
        for block_id, disk_id, host_url in replicas_to_delete:
            deleted_calls.append((str(block_id), disk_id, host_url))

    monkeypatch.setattr(
        "src.controller.routes_metadata.delete_physical_replicas_on_nodes",
        fake_delete_physical_replicas,
    )

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as ac:
        ac.deleted_calls = deleted_calls  # type: ignore[attr-defined]
        yield ac

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await init_db()
    await close_db()


async def register_five_nodes(ac: AsyncClient) -> None:
    """Registra 5 nós de armazenamento em máquinas distintas com 2 discos cada."""
    for i in range(1, 6):
        payload = {
            "node_id": f"node-{i}",
            "host_url": f"http://node-{i}:800{i}",
            "machine_id": f"machine-{i}",
            "disks": [
                {
                    "disk_id": f"node-{i}:disk-a",
                    "mount_path": "/data/disk_a",
                    "total_bytes": 100 * 1024 * 1024,
                    "used_bytes": 10 * 1024 * 1024 * i,
                    "is_active": True,
                },
                {
                    "disk_id": f"node-{i}:disk-b",
                    "mount_path": "/data/disk_b",
                    "total_bytes": 100 * 1024 * 1024,
                    "used_bytes": 5 * 1024 * 1024 * i,
                    "is_active": True,
                },
            ],
            "existing_blocks": {},
        }
        resp = await ac.post("/nodes/register", json=payload)
        assert resp.status_code == 200


@pytest.mark.asyncio
async def test_directory_operations_and_move(client: AsyncClient) -> None:
    """Testa criação, listagem, movimentação e deleção de diretórios (RF1)."""
    # 1. Cria diretório aninhado /projetos/2026/relatorios
    resp = await client.post("/dirs", json={"path": "/projetos/2026/relatorios", "parents": True})
    assert resp.status_code == 201
    data = resp.json()
    assert data["path"] == "/projetos/2026/relatorios"
    assert data["is_dir"] is True
    assert data["status"] == EntryStatus.DIRECTORY.value

    # 2. Lista diretório raiz '/'
    ls_root = await client.get("/dirs", params={"path": "/"})
    assert ls_root.status_code == 200
    assert ls_root.json()["total_items"] == 1
    assert ls_root.json()["entries"][0]["path"] == "/projetos"

    # 3. Move /projetos/2026 para /projetos/2027
    mv_resp = await client.patch(
        "/entries/move",
        json={"source_path": "/projetos/2026", "destination_path": "/projetos/2027"},
    )
    assert mv_resp.status_code == 200
    assert mv_resp.json()["path"] == "/projetos/2027"

    # O subdiretório deve ter sido atualizado recursivamente para /projetos/2027/relatorios
    meta_sub = await client.get("/files/metadata", params={"path": "/projetos/2027/relatorios"})
    assert meta_sub.status_code == 200
    assert meta_sub.json()["parent_path"] == "/projetos/2027"

    # 4. Deleção sem recursive=true em diretório não vazio deve falhar com 409
    del_fail = await client.delete("/entries", params={"path": "/projetos", "recursive": False})
    assert del_fail.status_code == 409

    # 5. Deleção recursiva remove toda a subárvore
    del_ok = await client.delete("/entries", params={"path": "/projetos", "recursive": True})
    assert del_ok.status_code == 200
    assert del_ok.json()["deleted_entries_count"] == 3


@pytest.mark.asyncio
async def test_allocate_commit_and_non_repetition(client: AsyncClient) -> None:
    """Testa alocação de blocos, regra de não repetição (RF3), quórum W e commit."""
    await register_five_nodes(client)

    chunk0 = b"bloco_dados_0" * 100
    chunk1 = b"bloco_dados_1" * 100
    full_data = chunk0 + chunk1

    alloc_req = {
        "path": "/docs/manual.bin",
        "size_bytes": len(full_data),
        "file_hash": sha256_hex(full_data),
        "is_encrypted": False,
        "replication_target": 3,
        "blocks": [
            {"block_index": 0, "size_bytes": len(chunk0), "block_hash": sha256_hex(chunk0)},
            {"block_index": 1, "size_bytes": len(chunk1), "block_hash": sha256_hex(chunk1)},
        ],
    }
    alloc_resp = await client.post("/files/allocate", json=alloc_req)
    assert alloc_resp.status_code == 201
    alloc_data = alloc_resp.json()
    entry_id = alloc_data["entry_id"]
    assert alloc_data["status"] == EntryStatus.WRITING.value
    assert len(alloc_data["blocks"]) == 2

    # Verifica regra de não repetição: cada bloco deve ter 3 nós, 3 discos e 3 máquinas distintas
    for blk in alloc_data["blocks"]:
        targets = blk["targets"]
        assert len(targets) == 3
        assert len({t["disk_id"] for t in targets}) == 3
        assert len({t["node_id"] for t in targets}) == 3
        assert len({t["machine_id"] for t in targets}) == 3

    # Enquanto estiver WRITING, leitura com for_read=true deve ser bloqueada (RF8)
    read_while_writing = await client.get(
        "/files/metadata",
        params={"path": "/docs/manual.bin", "for_read": True},
    )
    assert read_while_writing.status_code == 409

    # Confirma apenas W=2 réplicas para o bloco 0 e N=3 réplicas para o bloco 1 -> SUB_REPLICATED
    b0 = alloc_data["blocks"][0]
    b1 = alloc_data["blocks"][1]
    confirmed = [
        {"block_id": b0["block_id"], "node_id": b0["targets"][0]["node_id"], "disk_id": b0["targets"][0]["disk_id"]},
        {"block_id": b0["block_id"], "node_id": b0["targets"][1]["node_id"], "disk_id": b0["targets"][1]["disk_id"]},
        {"block_id": b1["block_id"], "node_id": b1["targets"][0]["node_id"], "disk_id": b1["targets"][0]["disk_id"]},
        {"block_id": b1["block_id"], "node_id": b1["targets"][1]["node_id"], "disk_id": b1["targets"][1]["disk_id"]},
        {"block_id": b1["block_id"], "node_id": b1["targets"][2]["node_id"], "disk_id": b1["targets"][2]["disk_id"]},
    ]
    commit_resp = await client.post(
        "/files/commit",
        json={"entry_id": entry_id, "confirmed_replicas": confirmed},
    )
    assert commit_resp.status_code == 200
    commit_data = commit_resp.json()
    assert commit_data["status"] == EntryStatus.SUB_REPLICATED.value
    assert commit_data["fully_replicated_blocks"] == 1
    assert commit_data["sub_replicated_blocks"] == 1


@pytest.mark.asyncio
async def test_concurrency_lease_conflict_and_expiration(client: AsyncClient) -> None:
    """Verifica que escrita concorrente é bloqueada durante lease ativo e liberada após expirar (RF8)."""
    await register_five_nodes(client)
    content = b"teste_concorrencia"

    req = {
        "path": "/concorrente.txt",
        "size_bytes": len(content),
        "file_hash": sha256_hex(content),
        "is_encrypted": False,
        "replication_target": 3,
        "blocks": [
            {"block_index": 0, "size_bytes": len(content), "block_hash": sha256_hex(content)},
        ],
    }

    # Cliente 1 inicia gravação
    r1 = await client.post("/files/allocate", json=req)
    assert r1.status_code == 201

    # Cliente 2 tenta gravar no mesmo caminho enquanto lease está ativo -> 409 Conflict
    r2 = await client.post("/files/allocate", json=req)
    assert r2.status_code == 409

    # Simula expiração do lease no banco de dados
    session_factory = get_session_factory()
    async with session_factory() as session:
        stmt = select(Entry).where(Entry.path == "/concorrente.txt")
        entry = (await session.execute(stmt)).scalar_one()
        entry.lease_expires_at = utc_now() - timedelta(seconds=10)
        await session.commit()

    # Agora o Cliente 2 consegue alocar normalmente (o lease expirado do Cliente 1 é limpo)
    r3 = await client.post("/files/allocate", json=req)
    assert r3.status_code == 201


@pytest.mark.asyncio
async def test_report_corruption_and_file_delete_physical_blocks(
    client: AsyncClient,
    monkeypatch,
) -> None:
    """Testa reporte de corrupção (RF4) e disparo de deleção física ao remover arquivo."""
    await register_five_nodes(client)
    content = b"arquivo_integro_para_teste_corrupcao"

    # Evita chamada HTTP real na cópia nó-a-nó durante o teste
    replicated_calls: list[tuple[str, str, str]] = []

    async def fake_replicate_background(
        block_id,
        source_node_url,
        source_disk_id,
        target_node_id,
        target_node_url,
        target_disk_id,
        expected_hash,
        block_size_bytes=0,
    ):
        replicated_calls.append((str(block_id), target_node_id, target_disk_id))

    monkeypatch.setattr(
        "src.controller.routes_metadata._replicate_corrupted_block_background",
        fake_replicate_background,
    )

    alloc_resp = await client.post(
        "/files/allocate",
        json={
            "path": "/dados/importante.dat",
            "size_bytes": len(content),
            "file_hash": sha256_hex(content),
            "is_encrypted": False,
            "replication_target": 3,
            "blocks": [
                {"block_index": 0, "size_bytes": len(content), "block_hash": sha256_hex(content)},
            ],
        },
    )
    assert alloc_resp.status_code == 201
    alloc_data = alloc_resp.json()
    blk = alloc_data["blocks"][0]

    # Confirma todas as 3 réplicas -> HEALTHY
    confirmed = [
        {"block_id": blk["block_id"], "node_id": t["node_id"], "disk_id": t["disk_id"]}
        for t in blk["targets"]
    ]
    commit_resp = await client.post(
        "/files/commit",
        json={"entry_id": alloc_data["entry_id"], "confirmed_replicas": confirmed},
    )
    assert commit_resp.status_code == 200
    assert commit_resp.json()["status"] == EntryStatus.HEALTHY.value

    # Reporta corrupção na primeira réplica
    corrupted_target = blk["targets"][0]
    rep_resp = await client.post(
        "/blocks/report-corruption",
        json={
            "block_id": blk["block_id"],
            "node_id": corrupted_target["node_id"],
            "disk_id": corrupted_target["disk_id"],
            "reporter": "client",
        },
    )
    assert rep_resp.status_code == 200
    rep_data = rep_resp.json()
    assert rep_data["re_replication_triggered"] is True
    assert rep_data["file_status"] == EntryStatus.RECOVERING.value
    assert len(replicated_calls) == 1
    # O nó escolhido para re-replicação não pode ser nenhum dos 3 originais
    original_nodes = {t["node_id"] for t in blk["targets"]}
    assert replicated_calls[0][1] not in original_nodes

    # Remove o arquivo e verifica que as deleções físicas foram agendadas
    del_resp = await client.delete("/entries", params={"path": "/dados/importante.dat"})
    assert del_resp.status_code == 200
    assert del_resp.json()["scheduled_replica_deletions"] >= 2


@pytest.mark.asyncio
async def test_move_file_overwrite_and_under_replicated_allocation(client: AsyncClient) -> None:
    """Testa renomear arquivo, sobrescrever arquivo existente e alocação com menos máquinas que N."""
    # Registra apenas 2 máquinas para testar N=3 com allow_under_replicated_writes=true
    for i in range(1, 3):
        await client.post(
            "/nodes/register",
            json={
                "node_id": f"node-{i}",
                "host_url": f"http://node-{i}:800{i}",
                "machine_id": f"machine-{i}",
                "disks": [
                    {
                        "disk_id": f"node-{i}:disk-a",
                        "mount_path": "/data/disk_a",
                        "total_bytes": 50 * 1024 * 1024,
                        "used_bytes": 1024,
                        "is_active": True,
                    }
                ],
                "existing_blocks": {},
            },
        )

    data_v1 = b"versao_1"
    alloc1 = await client.post(
        "/files/allocate",
        json={
            "path": "/notas.txt",
            "size_bytes": len(data_v1),
            "file_hash": sha256_hex(data_v1),
            "is_encrypted": False,
            "replication_target": 3,
            "blocks": [{"block_index": 0, "size_bytes": len(data_v1), "block_hash": sha256_hex(data_v1)}],
        },
    )
    assert alloc1.status_code == 201
    a1 = alloc1.json()
    assert a1["under_replicated_warning"] is not None
    assert len(a1["blocks"][0]["targets"]) == 2

    # Faz commit das 2 réplicas disponíveis
    b0 = a1["blocks"][0]
    c1 = await client.post(
        "/files/commit",
        json={
            "entry_id": a1["entry_id"],
            "confirmed_replicas": [
                {"block_id": b0["block_id"], "node_id": t["node_id"], "disk_id": t["disk_id"]}
                for t in b0["targets"]
            ],
        },
    )
    assert c1.status_code == 200
    assert c1.json()["status"] == EntryStatus.SUB_REPLICATED.value

    # Move /notas.txt -> /arquivados/notas_v1.txt
    mv = await client.patch(
        "/entries/move",
        json={"source_path": "/notas.txt", "destination_path": "/arquivados/notas_v1.txt"},
    )
    assert mv.status_code == 200
    assert mv.json()["path"] == "/arquivados/notas_v1.txt"

    # Sobrescreve /arquivados/notas_v1.txt com nova versão
    data_v2 = b"versao_2_atualizada"
    alloc2 = await client.post(
        "/files/allocate",
        json={
            "path": "/arquivados/notas_v1.txt",
            "size_bytes": len(data_v2),
            "file_hash": sha256_hex(data_v2),
            "is_encrypted": False,
            "replication_target": 2,
            "blocks": [{"block_index": 0, "size_bytes": len(data_v2), "block_hash": sha256_hex(data_v2)}],
        },
    )
    assert alloc2.status_code == 201


@pytest.mark.asyncio
async def test_safe_overwrite_preserves_previous_version_until_commit(client: AsyncClient) -> None:
    """Garante que sobrescrita falha/expirada nunca apaga a versão confirmada anterior (RF8, RF10)."""
    await register_five_nodes(client)

    v1 = b"conteudo_importante_versao_1"
    alloc_v1 = (
        await client.post(
            "/files/allocate",
            json={
                "path": "/seguro/contrato.pdf",
                "size_bytes": len(v1),
                "file_hash": sha256_hex(v1),
                "is_encrypted": False,
                "replication_target": 3,
                "blocks": [{"block_index": 0, "size_bytes": len(v1), "block_hash": sha256_hex(v1)}],
            },
        )
    ).json()
    b_v1 = alloc_v1["blocks"][0]
    commit_v1 = await client.post(
        "/files/commit",
        json={
            "entry_id": alloc_v1["entry_id"],
            "confirmed_replicas": [
                {"block_id": b_v1["block_id"], "node_id": t["node_id"], "disk_id": t["disk_id"]}
                for t in b_v1["targets"]
            ],
        },
    )
    assert commit_v1.status_code == 200
    assert commit_v1.json()["status"] == EntryStatus.HEALTHY.value

    # Inicia uma sobrescrita (v2), mas NÃO faz commit
    v2_abortada = b"versao_2_incompleta_que_vai_expirar"
    alloc_v2_fail = await client.post(
        "/files/allocate",
        json={
            "path": "/seguro/contrato.pdf",
            "size_bytes": len(v2_abortada),
            "file_hash": sha256_hex(v2_abortada),
            "is_encrypted": False,
            "replication_target": 3,
            "blocks": [{"block_index": 0, "size_bytes": len(v2_abortada), "block_hash": sha256_hex(v2_abortada)}],
        },
    )
    assert alloc_v2_fail.status_code == 201
    staging_id = alloc_v2_fail.json()["entry_id"]

    # Outra tentativa simultânea de sobrescrita deve ser bloqueada com 409
    conflict_resp = await client.post(
        "/files/allocate",
        json={
            "path": "/seguro/contrato.pdf",
            "size_bytes": len(v2_abortada),
            "file_hash": sha256_hex(v2_abortada),
            "is_encrypted": False,
            "replication_target": 3,
            "blocks": [{"block_index": 0, "size_bytes": len(v2_abortada), "block_hash": sha256_hex(v2_abortada)}],
        },
    )
    assert conflict_resp.status_code == 409

    # Enquanto v2 está em escrita, leitores continuam lendo v1 íntegra (sem leitura parcial!)
    read_v1 = await client.get(
        "/files/metadata",
        params={"path": "/seguro/contrato.pdf", "for_read": True},
    )
    assert read_v1.status_code == 200
    assert read_v1.json()["file_hash"] == sha256_hex(v1)
    assert read_v1.json()["blocks"][0]["block_id"] == b_v1["block_id"]

    # Simula expiração do lease da sobrescrita v2 abandonada
    session_factory = get_session_factory()
    async with session_factory() as session:
        stmt = select(Entry).where(Entry.entry_id == staging_id)
        staging_entry = (await session.execute(stmt)).scalar_one()
        staging_entry.lease_expires_at = utc_now() - timedelta(seconds=10)
        await session.commit()

    # Após limpeza do lease expirado, v1 permanece 100% preservada!
    meta_after_expire = await client.get(
        "/files/metadata",
        params={"path": "/seguro/contrato.pdf", "for_read": True},
    )
    assert meta_after_expire.status_code == 200
    assert meta_after_expire.json()["file_hash"] == sha256_hex(v1)
    assert not any(call[0] == b_v1["block_id"] for call in client.deleted_calls)  # type: ignore[attr-defined]

    # Agora realiza uma sobrescrita v3 completa até o commit -> substitui v1 atomicamente e apaga blocos antigos
    v3_ok = b"versao_3_confirmada_com_sucesso"
    alloc_v3 = (
        await client.post(
            "/files/allocate",
            json={
                "path": "/seguro/contrato.pdf",
                "size_bytes": len(v3_ok),
                "file_hash": sha256_hex(v3_ok),
                "is_encrypted": False,
                "replication_target": 3,
                "blocks": [{"block_index": 0, "size_bytes": len(v3_ok), "block_hash": sha256_hex(v3_ok)}],
            },
        )
    ).json()
    b_v3 = alloc_v3["blocks"][0]
    commit_v3 = await client.post(
        "/files/commit",
        json={
            "entry_id": alloc_v3["entry_id"],
            "confirmed_replicas": [
                {"block_id": b_v3["block_id"], "node_id": t["node_id"], "disk_id": t["disk_id"]}
                for t in b_v3["targets"]
            ],
        },
    )
    assert commit_v3.status_code == 200
    assert commit_v3.json()["path"] == "/seguro/contrato.pdf"

    meta_v3 = (await client.get("/files/metadata", params={"path": "/seguro/contrato.pdf"})).json()
    assert meta_v3["file_hash"] == sha256_hex(v3_ok)
    assert meta_v3["blocks"][0]["block_id"] == b_v3["block_id"]
    assert any(call[0] == b_v1["block_id"] for call in client.deleted_calls)  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_move_blocks_active_descendant_lease_and_escapes_like_wildcards(
    client: AsyncClient,
) -> None:
    """Impede mover diretório com arquivo filho em WRITING e protege LIKE contra '%' e '_' (RF1, RF8)."""
    await register_five_nodes(client)
    payload = b"dados_em_escrita"

    # Cria diretórios com nomes que colidiriam se '_' e '%' não fossem escapados no LIKE:
    # '/lote_1' NÃO pode afetar '/loteX1' e '/100%' NÃO pode afetar '/1000'
    for p in ("/lote_1", "/loteX1", "/100%", "/1000"):
        r = await client.post("/dirs", json={"path": p})
        assert r.status_code == 201

    # Coloca um arquivo confirmado em /loteX1/intacto.txt e outro em /1000/intacto.txt
    for fpath in ("/loteX1/intacto.txt", "/1000/intacto.txt", "/lote_1/alvo.txt", "/100%/alvo.txt"):
        alloc = (
            await client.post(
                "/files/allocate",
                json={
                    "path": fpath,
                    "size_bytes": len(payload),
                    "file_hash": sha256_hex(payload),
                    "is_encrypted": False,
                    "replication_target": 2,
                    "blocks": [{"block_index": 0, "size_bytes": len(payload), "block_hash": sha256_hex(payload)}],
                },
            )
        ).json()
        blk = alloc["blocks"][0]
        await client.post(
            "/files/commit",
            json={
                "entry_id": alloc["entry_id"],
                "confirmed_replicas": [
                    {"block_id": blk["block_id"], "node_id": t["node_id"], "disk_id": t["disk_id"]}
                    for t in blk["targets"]
                ],
            },
        )

    # Inicia escrita ativa (sem commit) em /lote_1/sub/em_andamento.bin
    alloc_writing = await client.post(
        "/files/allocate",
        json={
            "path": "/lote_1/sub/em_andamento.bin",
            "size_bytes": len(payload),
            "file_hash": sha256_hex(payload),
            "is_encrypted": False,
            "replication_target": 2,
            "blocks": [{"block_index": 0, "size_bytes": len(payload), "block_hash": sha256_hex(payload)}],
        },
    )
    assert alloc_writing.status_code == 201

    # Mover /lote_1 deve falhar com 409 porque há um descendente em WRITING
    mv_blocked = await client.patch(
        "/entries/move",
        json={"source_path": "/lote_1", "destination_path": "/lote_movido"},
    )
    assert mv_blocked.status_code == 409

    # Remove /100% recursivamente e move /loteX1: /1000/intacto.txt deve continuar intacto!
    del_pct = await client.delete("/entries", params={"path": "/100%", "recursive": True})
    assert del_pct.status_code == 200
    assert (await client.get("/files/metadata", params={"path": "/1000/intacto.txt"})).status_code == 200


@pytest.mark.asyncio
async def test_directory_replication_inheritance_and_draining_corruption_recovery(
    client: AsyncClient,
    monkeypatch,
) -> None:
    """Testa herança de N por diretório (RF3) e recuperação de corrupção a partir de nó DRAINING (RF4, RF7)."""
    await register_five_nodes(client)

    # Cria diretório /criticos com replication_target=4 -> subdiretórios e arquivos devem herdar N=4
    dir_resp = await client.post(
        "/dirs",
        json={"path": "/criticos", "parents": True, "replication_target": 4},
    )
    assert dir_resp.status_code == 201
    assert dir_resp.json()["replication_target"] == 4

    subdir_resp = await client.post("/dirs", json={"path": "/criticos/financeiro"})
    assert subdir_resp.status_code == 201
    assert subdir_resp.json()["replication_target"] == 4

    data = b"dados_criticos_herdados"
    alloc_inherited = (
        await client.post(
            "/files/allocate",
            json={
                "path": "/criticos/financeiro/balanco.csv",
                "size_bytes": len(data),
                "file_hash": sha256_hex(data),
                "is_encrypted": False,
                # replication_target omitido -> deve herdar 4 do diretório pai!
                "blocks": [{"block_index": 0, "size_bytes": len(data), "block_hash": sha256_hex(data)}],
            },
        )
    ).json()
    assert alloc_inherited["replication_target"] == 4
    assert len(alloc_inherited["blocks"][0]["targets"]) == 4

    # Agora testa recuperação de corrupção quando a única réplica íntegra restante está em um nó DRAINING
    replicated_sources: list[str] = []

    async def fake_replicate_bg(
        block_id,
        source_node_url,
        source_disk_id,
        target_node_id,
        target_node_url,
        target_disk_id,
        expected_hash,
        block_size_bytes=0,
    ):
        replicated_sources.append(source_node_url)

    monkeypatch.setattr(
        "src.controller.routes_metadata._replicate_corrupted_block_background",
        fake_replicate_bg,
    )

    data_drain = b"recuperar_de_no_draining"
    alloc_d = (
        await client.post(
            "/files/allocate",
            json={
                "path": "/drain_source.bin",
                "size_bytes": len(data_drain),
                "file_hash": sha256_hex(data_drain),
                "is_encrypted": False,
                "replication_target": 2,
                "blocks": [{"block_index": 0, "size_bytes": len(data_drain), "block_hash": sha256_hex(data_drain)}],
            },
        )
    ).json()
    blk_d = alloc_d["blocks"][0]
    t0, t1 = blk_d["targets"][0], blk_d["targets"][1]
    await client.post(
        "/files/commit",
        json={
            "entry_id": alloc_d["entry_id"],
            "confirmed_replicas": [
                {"block_id": blk_d["block_id"], "node_id": t0["node_id"], "disk_id": t0["disk_id"]},
                {"block_id": blk_d["block_id"], "node_id": t1["node_id"], "disk_id": t1["disk_id"]},
            ],
        },
    )

    # Coloca t0 em DRAINING e corrompe t1 (ALIVE): o controlador deve usar t0 (DRAINING) como fonte!
    await client.post(f"/nodes/{t0['node_id']}/drain")
    rep_corrupt = await client.post(
        "/blocks/report-corruption",
        json={
            "block_id": blk_d["block_id"],
            "node_id": t1["node_id"],
            "disk_id": t1["disk_id"],
            "reporter": "scrubber",
        },
    )
    assert rep_corrupt.status_code == 200
    assert rep_corrupt.json()["re_replication_triggered"] is True
    assert rep_corrupt.json()["file_status"] == EntryStatus.RECOVERING.value
    assert replicated_sources == [t0["host_url"]]




@pytest.mark.asyncio
async def test_directory_persists_after_reopening_database(client: AsyncClient) -> None:
    """O controlador reencontra o diretório e seu fator N em uma nova conexão."""
    response = await client.post("/dirs", json={"path": "/persistencia", "replication_target": 2})
    response.raise_for_status()
    await close_db()
    configure_database()
    await init_db()
    metadata = await client.get("/files/metadata", params={"path": "/persistencia"})
    metadata.raise_for_status()
    assert metadata.json()["is_dir"]
    assert metadata.json()["replication_target"] == 2

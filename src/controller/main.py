"""Aplicação principal FastAPI do Controlador + Nó de Metadados."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from src.common.logger import get_logger
from src.controller.database import close_db, get_session_factory, init_db
from src.controller.metrics import get_metrics_collector
from src.controller.monitor import (
    cleanup_orphaned_copying_replicas,
    cluster_monitor_loop,
    lease_cleanup_loop,
)
from src.controller.routes_cluster import router as cluster_router
from src.controller.routes_metadata import (
    delete_physical_replicas_on_nodes,
    router as metadata_router,
)
from src.controller.web_ui import router as web_ui_router

logger = get_logger("controller.main")


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    """Gerencia o ciclo de vida do Controlador: inicializa DB e tarefas em background."""
    await init_db()
    session_factory = get_session_factory()
    async with session_factory() as session:
        orphaned_copying = await cleanup_orphaned_copying_replicas(session)
    if orphaned_copying:
        asyncio.create_task(delete_physical_replicas_on_nodes(orphaned_copying))
    stop_event = asyncio.Event()
    lease_task = asyncio.create_task(lease_cleanup_loop(stop_event))
    monitor_task = asyncio.create_task(cluster_monitor_loop(stop_event))
    logger.info("controller_started")
    try:
        yield
    finally:
        stop_event.set()
        lease_task.cancel()
        monitor_task.cancel()
        for task in (lease_task, monitor_task):
            try:
                await task
            except asyncio.CancelledError:
                pass
        await close_db()
        logger.info("controller_stopped")


app = FastAPI(
    title="DComp Drive — Controlador e Nó de Metadados",
    version="1.0.0",
    description="Plano de Controle e Metadados do Sistema Distribuído de Armazenamento de Arquivos.",
    lifespan=lifespan,
)

app.include_router(metadata_router)
app.include_router(cluster_router)
app.include_router(web_ui_router)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    """Mede latência e vazão de todas as requisições HTTP do Controlador."""
    started = time.perf_counter()
    status_code = 500
    response = None
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        route = request.scope.get("route")
        route_path = getattr(route, "path", request.url.path)
        route_key = f"{request.method} {route_path}"
        get_metrics_collector().record_request(route_key, elapsed_ms, status_code)
        if response is not None:
            response.headers["X-Process-Time-Ms"] = f"{elapsed_ms:.3f}"


@app.get("/health", tags=["Health"])
async def healthcheck() -> dict[str, str]:
    """Endpoint simples de verificação de saúde do Controlador."""
    return {"status": "ok", "component": "controller"}

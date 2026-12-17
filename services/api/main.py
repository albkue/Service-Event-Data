from __future__ import annotations

import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response, status

from services.api.config import Settings, get_settings
from services.api.db import DatabaseManager
from services.api.metrics import (
    HTTP_REQUEST_DURATION_SECONDS,
    HTTP_REQUESTS_TOTAL,
    render_metrics,
)
from services.api.routers import drivers, parts, requests, search_events

logger = logging.getLogger("sedp.api")


def create_app(settings: Settings | None = None, db_override: object | None = None) -> FastAPI:
    cfg = settings or get_settings()
    logging.basicConfig(
        level=getattr(logging, cfg.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if db_override is not None:
            app.state.db_manager = None
            app.state.db = db_override
            yield
            return

        manager = DatabaseManager(cfg.mongo_uri, cfg.mongo_database)
        await manager.connect()
        app.state.db_manager = manager
        app.state.db = manager.db
        logger.info("Connected to MongoDB database '%s'", cfg.mongo_database)
        try:
            yield
        finally:
            await manager.close()
            logger.info("Closed MongoDB connection")

    app = FastAPI(
        title="Service-Event Data Platform API",
        version="0.1.0",
        description=(
            "Operational API for roadside-assistance requests, drivers, parts, and searches."
        ),
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def metrics_middleware(request: Request, call_next) -> Response:
        start = time.perf_counter()
        response = await call_next(request)
        duration = time.perf_counter() - start
        route = request.scope.get("route")
        route_path = getattr(route, "path", request.url.path)
        HTTP_REQUESTS_TOTAL.labels(
            method=request.method,
            path=route_path,
            status_code=str(response.status_code),
        ).inc()
        HTTP_REQUEST_DURATION_SECONDS.labels(
            method=request.method,
            path=route_path,
        ).observe(duration)
        return response

    @app.get("/health", tags=["ops"])
    async def health() -> dict[str, str]:
        return {"status": "ok", "environment": cfg.environment}

    @app.get("/ready", tags=["ops"])
    async def ready(request: Request, response: Response) -> dict[str, object]:
        manager: DatabaseManager | None = getattr(request.app.state, "db_manager", None)
        if manager is None:
            return {"status": "ready", "mode": "injected_db"}
        try:
            mongo_state = await manager.ping()
            return {"status": "ready", "mongo": mongo_state}
        except Exception as exc:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
            return {"status": "not_ready", "error": str(exc)}

    @app.get("/metrics", tags=["ops"])
    async def metrics() -> Response:
        payload, content_type = render_metrics()
        return Response(content=payload, media_type=content_type)

    app.include_router(requests.router)
    app.include_router(drivers.router)
    app.include_router(parts.parts_router)
    app.include_router(parts.classes_router)
    app.include_router(search_events.router)

    return app


app = create_app()

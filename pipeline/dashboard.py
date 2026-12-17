"""FastAPI dashboard API and static page for the live weather pipeline."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .config import Settings
from .db import Store

logger = logging.getLogger("pipeline.dashboard")
STATIC_DIR = Path(__file__).resolve().parent / "static"


def create_app(settings: Settings | None = None, store: Store | None = None) -> FastAPI:
    resolved_settings = settings or Settings.from_env()
    injected_store = store

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if injected_store is None:
            live_store = Store(
                resolved_settings.database_url, resolved_settings.schema_path
            )
            live_store.wait_until_ready()
            live_store.ensure_schema()
            app.state.store = live_store
        else:
            app.state.store = injected_store
        logger.info(
            "Dashboard ready host=%s port=%d backend=%s",
            resolved_settings.dashboard_host,
            resolved_settings.dashboard_port,
            resolved_settings.backend,
        )
        yield

    app = FastAPI(
        title="Skyline Weather Pipeline API",
        description="Live weather observations served from PostgreSQL.",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    def get_store(request: Request) -> Store:
        return request.app.state.store

    @app.get("/", include_in_schema=False)
    def index() -> FileResponse:
        return FileResponse(
            STATIC_DIR / "index.html",
            headers={"Cache-Control": "no-cache"},
        )

    @app.get("/api/health")
    def health(request: Request) -> dict[str, Any]:
        live_store = get_store(request)
        if not live_store.ping():
            raise HTTPException(status_code=503, detail="PostgreSQL is unavailable")
        return {
            "status": "ok",
            "database": True,
            "queue_backend": resolved_settings.backend,
        }

    @app.get("/api/overview")
    def overview(
        request: Request,
        response: Response,
        minutes: int = Query(default=15, ge=1, le=180),
        limit: int = Query(default=12, ge=1, le=50),
    ) -> dict[str, Any]:
        response.headers["Cache-Control"] = "no-store"
        live_store = get_store(request)
        try:
            return live_store.overview(minutes=minutes, limit=limit)
        except psycopg.Error as exc:
            logger.exception("Overview query failed")
            raise HTTPException(
                status_code=503, detail="PostgreSQL query failed"
            ) from exc

    return app


app = create_app()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    runtime_settings = Settings.from_env()
    uvicorn.run(
        create_app(runtime_settings),
        host=runtime_settings.dashboard_host,
        port=runtime_settings.dashboard_port,
        log_level="info",
    )

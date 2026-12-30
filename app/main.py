from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app import config
from app.api import router
from app.control import (
    CapacityError,
    Conflict,
    ControlDB,
    ControlError,
    NotFound,
    StaleCallback,
    StaleInstance,
)
from app.scheduler import ScheduleError

logger = logging.getLogger(__name__)
STATIC_DIR = Path(__file__).resolve().parent / "static"


async def _heartbeat_monitor(database: ControlDB) -> None:
    while True:
        await asyncio.sleep(config.HEARTBEAT_CHECK_INTERVAL_SECONDS)
        try:
            database.quarantine_stale_nodes(
                now=time.time(), timeout=config.HEARTBEAT_TIMEOUT_SECONDS
            )
        except Exception:
            logger.exception("Heartbeat monitor failed")


def create_app(
    *,
    db_path: str | Path | None = None,
    start_monitor: bool = True,
) -> FastAPI:
    database_path = Path(db_path) if db_path is not None else config.DB_PATH

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        database = ControlDB(database_path)
        database.ensure_default_nodes(
            node_count=config.DEFAULT_NODE_COUNT,
            gpus_per_node=config.DEFAULT_GPUS_PER_NODE,
        )
        app.state.db = database
        monitor = None
        if start_monitor:
            monitor = asyncio.create_task(_heartbeat_monitor(database))
        try:
            yield
        finally:
            if monitor is not None:
                monitor.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await monitor

    app = FastAPI(
        title="GPU Task Scheduler",
        description="Multi-node GPU scheduling simulator and heartbeat / allocation control plane.",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.include_router(router)
    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

        @app.get("/", include_in_schema=False)
        def index():
            return FileResponse(STATIC_DIR / "index.html")

    @app.exception_handler(NotFound)
    async def not_found_handler(request: Request, exc: NotFound):
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.exception_handler(CapacityError)
    async def capacity_handler(request: Request, exc: CapacityError):
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.exception_handler(Conflict)
    async def conflict_handler(request: Request, exc: Conflict):
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.exception_handler(StaleInstance)
    async def stale_instance_handler(request: Request, exc: StaleInstance):
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.exception_handler(StaleCallback)
    async def stale_callback_handler(request: Request, exc: StaleCallback):
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.exception_handler(ControlError)
    async def control_handler(request: Request, exc: ControlError):
        return JSONResponse(status_code=400, content={"detail": str(exc)})

    @app.exception_handler(ScheduleError)
    async def schedule_handler(request: Request, exc: ScheduleError):
        return JSONResponse(status_code=400, content={"detail": str(exc)})

    @app.exception_handler(ValueError)
    async def value_handler(request: Request, exc: ValueError):
        return JSONResponse(status_code=400, content={"detail": str(exc)})

    return app


app = create_app()

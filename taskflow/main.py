import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from time import perf_counter
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from sqlalchemy import create_engine, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from taskflow.config import Settings
from taskflow.db import get_session
from taskflow.jobs import router as jobs_router
from taskflow.logging_config import configure_logging
from taskflow.models import Job, OutboxEvent

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    config = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_logging(config.log_level)
        engine = create_engine(
            config.database_url,
            connect_args={"connect_timeout": 3},
            pool_pre_ping=True,
            hide_parameters=True,
        )
        app.state.sessions = sessionmaker(bind=engine)
        try:
            yield
        finally:
            engine.dispose()

    app = FastAPI(title="TaskFlow", lifespan=lifespan)
    app.include_router(jobs_router)

    @app.middleware("http")
    async def log_request(request: Request, call_next):
        start = perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            logger.info(
                "Request complete",
                extra={
                    "method": request.method,
                    "path": getattr(route, "path", "<unmatched>"),
                    "status_code": status_code,
                    "duration_ms": round((perf_counter() - start) * 1000, 2),
                },
            )

    @app.exception_handler(SQLAlchemyError)
    async def database_error(request: Request, exc: SQLAlchemyError) -> JSONResponse:
        logger.error(
            "Database operation failed", extra={"error_type": type(exc).__name__}
        )
        return JSONResponse(status_code=500, content={"detail": "Database operation failed"})

    @app.get("/health/live")
    def liveness() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/health/ready")
    def readiness(session: Annotated[Session, Depends(get_session)]) -> dict[str, str]:
        try:
            session.execute(select(Job.id).limit(1))
            session.execute(select(OutboxEvent.id).limit(1))
        except SQLAlchemyError as exc:
            logger.warning(
                "Database readiness check failed",
                extra={"error_type": type(exc).__name__},
            )
            raise HTTPException(status_code=503, detail="Database unavailable") from exc
        return {"status": "ok"}

    return app

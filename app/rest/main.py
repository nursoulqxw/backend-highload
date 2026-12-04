"""REST/JSON baseline. Run: uvicorn app.rest.main:app --port 8000"""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST

from app.config import get_settings
from app.core.errors import BACKEND_ERRORS
from app.core.events import publisher
from app.core.faults import FaultInjector
from app.core.local_cache import local_cache
from app.core.metrics import render_metrics
from app.core.resources import create_pool, create_read_pool, create_redis
from app.rest.routes import router

# Uvicorn only sets up its own loggers. Without this, our log.info(...) (e.g. "Kafka producer
# started") is dropped: the default level is WARNING.
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    app.state.pool = await create_pool(settings)
    app.state.read_pool = await create_read_pool(settings, app.state.pool)
    app.state.redis = create_redis(settings)
    app.state.faults = FaultInjector.from_settings(settings)
    await publisher.start(settings)
    local_cache.configure(settings.local_cache_ttl_seconds, settings.local_cache_max_size)
    try:
        yield
    finally:
        await publisher.stop()
        await app.state.redis.aclose()
        if app.state.read_pool is not app.state.pool:
            await app.state.read_pool.close()
        await app.state.pool.close()


app = FastAPI(title="T7 Like & View Counter (REST)", lifespan=lifespan)
app.include_router(router)


def service_unavailable_response(exc: Exception) -> JSONResponse:
    return JSONResponse({"detail": f"backend unavailable: {type(exc).__name__}"}, status_code=503)


async def backend_error_handler(request: Request, exc: Exception) -> JSONResponse:
    """Postgres or Redis was too slow (timeout) or down, or an injected fault -> 503, the client may retry."""
    return service_unavailable_response(exc)


for error_class in BACKEND_ERRORS:
    app.add_exception_handler(error_class, backend_error_handler)


@app.get("/health")
async def health(request: Request):
    try:
        await request.app.state.pool.fetchval("SELECT 1")
        await request.app.state.redis.ping()
    except BACKEND_ERRORS as exc:
        return service_unavailable_response(exc)
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    """Prometheus reads this page every 5 s."""
    return Response(render_metrics(), media_type=CONTENT_TYPE_LATEST)

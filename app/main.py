from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from app.api.v1.domains import router as domains_router
from app.analytics.routes import router as analytics_router
from app.api.v1.logs import router as logs_router
from app.api.v1.events import router as events_router
from app.api.v1.wms.tsd_registration_events import router as tsd_registration_events_router
from app.db.clickhouse import get_clickhouse_client


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    try:
        if get_clickhouse_client.cache_info().currsize:
            get_clickhouse_client().close()
            get_clickhouse_client.cache_clear()
    except Exception:
        pass


app = FastAPI(
    title="1C Analytics · ClickHouse API",
    description="Read-only API for 1C event data stored in ClickHouse.",
    version="0.6.0",
    lifespan=lifespan,
)
app.include_router(logs_router, prefix="/api/v1")
# Legacy path remains unchanged for existing clients.
app.include_router(events_router, prefix="/api/v1")
# New domain-specific path uses the same WMS Tech Log handler.
app.include_router(events_router, prefix="/api/v1/wms/tech-log")
app.include_router(tsd_registration_events_router, prefix="/api/v1")


@app.get("/health", tags=["Health"])
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready", tags=["Health"])
@app.get("/health/clickhouse", tags=["Health"], include_in_schema=False)
def readiness() -> dict[str, str]:
    try:
        get_clickhouse_client().query("SELECT 1", settings={"max_execution_time": 5, "readonly": 1})
        return {"status": "ok", "clickhouse": "connected"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail="ClickHouse is unavailable") from exc


app.include_router(domains_router, prefix="/api/v1")
app.include_router(analytics_router)


@app.get("/", include_in_schema=False)
def root():
    return {"service": "ClickHouse API", "docs": "/docs", "health": "/health"}

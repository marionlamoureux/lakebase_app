"""FastAPI application backed by Databricks Lakebase Provisioned."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

from fastapi import FastAPI

from .db import (
    init_database,
    is_dynamic_token_mode,
    is_postgres_configured,
    run_migrations,
    start_token_refresh,
    stop_token_refresh,
)
from .routers import health_router, items_router

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting Lakebase app...")

    if is_postgres_configured():
        try:
            init_database()
            if is_dynamic_token_mode():
                await start_token_refresh()
            asyncio.create_task(asyncio.to_thread(run_migrations))
            logger.info("Database initialized")
        except Exception as e:
            logger.warning(f"Database init failed: {e}. App will run without DB.")
    else:
        logger.warning("Database not configured. Set LAKEBASE_PG_URL or LAKEBASE_INSTANCE_NAME + LAKEBASE_DATABASE_NAME")

    yield

    await stop_token_refresh()
    logger.info("Shutting down")


app = FastAPI(
    title="Lakebase App",
    description="CRUD API backed by Databricks Lakebase Provisioned",
    lifespan=lifespan,
)

app.include_router(health_router, tags=["health"])
app.include_router(items_router, prefix="/api", tags=["items"])


@app.get("/")
async def root():
    return {"message": "Lakebase App", "docs": "/docs"}

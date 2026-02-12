"""Health check endpoints."""

from fastapi import APIRouter
from sqlalchemy import text

from ..db.database import get_engine, is_postgres_configured

router = APIRouter()


@router.get("/health")
async def health():
    """Health check endpoint."""
    db_status = "not_configured"
    if is_postgres_configured():
        try:
            engine = get_engine()
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            db_status = "connected"
        except Exception as e:
            db_status = f"error: {e}"

    return {"status": "ok", "database": db_status}

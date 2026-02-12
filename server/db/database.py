"""Async database connection with Lakebase OAuth token refresh.

Supports two modes:
1. Static URL (local dev): LAKEBASE_PG_URL with embedded password
2. Dynamic OAuth (production): LAKEBASE_INSTANCE_NAME + LAKEBASE_DATABASE_NAME
"""

import asyncio
import logging
import os
import socket
import subprocess
import uuid
from contextlib import asynccontextmanager
from typing import AsyncGenerator, Optional

from sqlalchemy import URL, event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from .models import Base

logger = logging.getLogger(__name__)

_engine: Optional[AsyncEngine] = None
_async_session_maker: Optional[async_sessionmaker[AsyncSession]] = None
_current_token: Optional[str] = None
_token_refresh_task: Optional[asyncio.Task] = None
_lakebase_instance_name: Optional[str] = None

TOKEN_REFRESH_INTERVAL_SECONDS = 50 * 60  # 50 minutes (tokens expire after 1 hour)


def _resolve_hostname(hostname: str) -> Optional[str]:
    """Resolve hostname to IP, falling back to dig on macOS."""
    try:
        result = socket.getaddrinfo(hostname, 5432)
        if result:
            return result[0][4][0]
    except socket.gaierror:
        pass

    try:
        result = subprocess.run(
            ["dig", "+short", hostname, "A"],
            capture_output=True, text=True, timeout=10,
        )
        ips = [l for l in result.stdout.strip().split("\n") if l and l[0].isdigit()]
        if ips:
            return ips[0]
    except Exception:
        pass
    return None


def _get_workspace_client():
    """Get Databricks WorkspaceClient for token generation."""
    try:
        from databricks.sdk import WorkspaceClient

        if os.environ.get("DATABRICKS_CLIENT_ID") and os.environ.get("DATABRICKS_CLIENT_SECRET"):
            return WorkspaceClient(
                host=os.environ.get("DATABRICKS_HOST", ""),
                client_id=os.environ.get("DATABRICKS_CLIENT_ID", ""),
                client_secret=os.environ.get("DATABRICKS_CLIENT_SECRET", ""),
            )
        return WorkspaceClient()
    except Exception as e:
        logger.debug(f"Could not create WorkspaceClient: {e}")
        return None


def _generate_lakebase_token(instance_name: str) -> Optional[str]:
    """Generate a fresh OAuth token for Lakebase connection."""
    client = _get_workspace_client()
    if not client:
        return None
    try:
        cred = client.database.generate_database_credential(
            request_id=str(uuid.uuid4()),
            instance_names=[instance_name],
        )
        logger.info(f"Generated Lakebase token for: {instance_name}")
        return cred.token
    except Exception as e:
        logger.error(f"Failed to generate Lakebase token: {e}")
        return None


async def _token_refresh_loop():
    """Background task to refresh Lakebase OAuth token every 50 minutes."""
    global _current_token
    while True:
        try:
            await asyncio.sleep(TOKEN_REFRESH_INTERVAL_SECONDS)
            if _lakebase_instance_name:
                new_token = await asyncio.to_thread(
                    _generate_lakebase_token, _lakebase_instance_name
                )
                if new_token:
                    _current_token = new_token
                    logger.info("Lakebase token refreshed")
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Token refresh error: {e}")


async def start_token_refresh():
    global _token_refresh_task
    if _token_refresh_task is None:
        _token_refresh_task = asyncio.create_task(_token_refresh_loop())
        logger.info("Started Lakebase token refresh task")


async def stop_token_refresh():
    global _token_refresh_task
    if _token_refresh_task is not None:
        _token_refresh_task.cancel()
        try:
            await _token_refresh_task
        except asyncio.CancelledError:
            pass
        _token_refresh_task = None


def is_postgres_configured() -> bool:
    return bool(
        os.environ.get("LAKEBASE_PG_URL")
        or (os.environ.get("LAKEBASE_INSTANCE_NAME") and os.environ.get("LAKEBASE_DATABASE_NAME"))
    )


def is_dynamic_token_mode() -> bool:
    return bool(
        not os.environ.get("LAKEBASE_PG_URL")
        and os.environ.get("LAKEBASE_INSTANCE_NAME")
        and os.environ.get("LAKEBASE_DATABASE_NAME")
    )


def init_database(database_url: Optional[str] = None) -> AsyncEngine:
    """Initialize async database engine with OAuth token injection."""
    global _engine, _async_session_maker, _current_token, _lakebase_instance_name

    url = database_url or os.environ.get("LAKEBASE_PG_URL")
    connect_args = {}

    if url:
        if url.startswith("postgresql://"):
            url = url.replace("postgresql://", "postgresql+psycopg://", 1)
        logger.info("Using static LAKEBASE_PG_URL")
    else:
        instance_name = os.environ.get("LAKEBASE_INSTANCE_NAME")
        database_name = os.environ.get("LAKEBASE_DATABASE_NAME")
        if not instance_name or not database_name:
            raise ValueError(
                "Set LAKEBASE_PG_URL or LAKEBASE_INSTANCE_NAME + LAKEBASE_DATABASE_NAME"
            )

        _lakebase_instance_name = instance_name
        client = _get_workspace_client()
        if not client:
            raise ValueError("Could not create Databricks WorkspaceClient")

        instance = client.database.get_database_instance(name=instance_name)
        host = instance.read_write_dns

        _current_token = _generate_lakebase_token(instance_name)
        if not _current_token:
            raise ValueError(f"Failed to generate token for: {instance_name}")

        username = (
            os.environ.get("LAKEBASE_USERNAME")
            or client.current_user.me().user_name
        )

        hostaddr = _resolve_hostname(host)
        if hostaddr:
            connect_args["hostaddr"] = hostaddr

        connect_args["sslmode"] = "require"

        url = URL.create(
            drivername="postgresql+psycopg",
            username=username,
            password="",
            host=host,
            port=int(os.environ.get("DATABRICKS_DATABASE_PORT", "5432")),
            database=database_name,
        )
        logger.info(f"Using dynamic OAuth for Lakebase: {instance_name}")

    _engine = create_async_engine(
        url,
        pool_size=5,
        max_overflow=10,
        pool_pre_ping=False,
        pool_recycle=3600,
        echo=False,
        connect_args=connect_args,
    )

    if _lakebase_instance_name:
        @event.listens_for(_engine.sync_engine, "do_connect")
        def provide_token(dialect, conn_rec, cargs, cparams):
            if _current_token:
                cparams["password"] = _current_token

    _async_session_maker = async_sessionmaker(
        _engine, class_=AsyncSession, expire_on_commit=False,
    )
    return _engine


def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        init_database()
    return _engine


@asynccontextmanager
async def session_scope() -> AsyncGenerator[AsyncSession, None]:
    if _async_session_maker is None:
        init_database()
    session = _async_session_maker()
    try:
        yield session
        await session.commit()
    except Exception:
        await session.rollback()
        raise
    finally:
        await session.close()


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency for database sessions."""
    async with session_scope() as session:
        yield session


async def create_tables():
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


def run_migrations() -> None:
    if not is_postgres_configured():
        return
    from pathlib import Path
    from alembic import command
    from alembic.config import Config

    logger.info("Running database migrations...")
    try:
        app_root = Path(__file__).parent.parent.parent
        ini_path = app_root / "alembic.ini"
        if not ini_path.exists():
            ini_path = Path("/app/python/source_code") / "alembic.ini"
        if not ini_path.exists():
            logger.warning("alembic.ini not found, skipping migrations")
            return

        cfg = Config(str(ini_path))
        alembic_dir = ini_path.parent / "alembic"
        if alembic_dir.exists():
            cfg.set_main_option("script_location", str(alembic_dir))
        command.upgrade(cfg, "head")
        logger.info("Migrations completed")
    except Exception as e:
        logger.error(f"Migration failed: {e}")
        raise

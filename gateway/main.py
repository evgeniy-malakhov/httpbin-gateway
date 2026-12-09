from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from gateway.api import add_error_handlers, create_router
from gateway.application import Gateway
from gateway.config import Settings
from gateway.http_limits import RequestLimits
from gateway.journal import SqlJournal
from gateway.upstream import Httpbin, upstream_client


def create_app(
    settings: Settings | None = None,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    config = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        db_options: dict[str, Any] = {"pool_pre_ping": True, "hide_parameters": True}
        if config.database_url.startswith("postgresql+asyncpg:"):
            db_options.update(
                pool_timeout=3,
                connect_args={
                    "timeout": 3,
                    "command_timeout": 6,
                    "server_settings": {"statement_timeout": "5000"},
                },
            )
        engine = create_async_engine(config.database_url, **db_options)
        try:
            async with upstream_client(config.upstream_url, transport) as client:
                app.state.gateway = Gateway(
                    Httpbin(
                        client, config.max_upstream_bytes, config.upstream_deadline
                    ),
                    SqlJournal(async_sessionmaker(engine)),
                )
                yield
        finally:
            await engine.dispose()

    app = FastAPI(title="httpbin gateway", lifespan=lifespan)
    app.add_middleware(
        RequestLimits,
        max_in_flight=config.max_in_flight,
        write_timeout=config.write_timeout,
    )

    add_error_handlers(app)
    app.include_router(create_router(config))
    return app


app = create_app()

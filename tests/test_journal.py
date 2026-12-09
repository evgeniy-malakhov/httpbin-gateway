from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import event, text
from sqlalchemy.engine import Connection, ExecutionContext
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from gateway.application import JournalUnavailable
from gateway.journal import Base, LoggedRequest, RequestParameter, SqlJournal


@pytest.mark.asyncio
async def test_page_uses_two_selects_and_breaks_timestamp_ties(tmp_path: Path) -> None:
    url = f"sqlite+aiosqlite:///{(tmp_path / 'journal.db').as_posix()}"
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine)
    journal = SqlJournal(sessions)
    statements: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def count_queries(
        conn: Connection,
        cursor: object,
        statement: str,
        parameters: Sequence[object],
        context: ExecutionContext | None,
        executemany: bool,
    ) -> None:
        if statement.lstrip().startswith("SELECT"):
            statements.append(statement)

    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        now = datetime.now(UTC)
        async with sessions.begin() as session:
            session.add_all(
                [
                    LoggedRequest(
                        created_at=now,
                        params=[
                            RequestParameter(
                                position=0, key=b"key", value=str(i).encode()
                            )
                        ],
                    )
                    for i in range(10)
                ]
            )
        first = await journal.page(1, 0)
        assert len(statements) == 2
        statements.clear()
        full = await journal.page(100, 0)
        assert len(statements) == 2
        assert first == full[:1]
        assert [row.id for row in full] == list(range(10, 0, -1))
        assert full[0].params == [("key", "9")]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_parameter_write_failure_rolls_back_parent(tmp_path: Path) -> None:
    url = f"sqlite+aiosqlite:///{(tmp_path / 'journal.db').as_posix()}"
    engine = create_async_engine(url)
    journal = SqlJournal(async_sessionmaker(engine))
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            await conn.execute(
                text(
                    "CREATE TRIGGER reject_param BEFORE INSERT ON request_parameters "
                    "BEGIN SELECT RAISE(ABORT, 'parameter write failed'); END"
                )
            )
        with pytest.raises(JournalUnavailable):
            await journal.append([("key", "value")])
        assert await journal.page(10, 0) == []
    finally:
        await engine.dispose()

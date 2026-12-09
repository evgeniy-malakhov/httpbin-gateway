from datetime import UTC, datetime

from sqlalchemy import (
    BigInteger,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    insert,
    literal,
    select,
    tuple_,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.orm import selectinload

from gateway.application import (
    JournalConflict,
    JournalCursor,
    JournalEntry,
    JournalIdentity,
    JournalUnavailable,
    Params,
)


class Base(DeclarativeBase):
    pass


class LoggedRequest(Base):
    __tablename__ = "logged_requests"

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), primary_key=True
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    key_hash: Mapped[bytes | None] = mapped_column(LargeBinary)
    query_hash: Mapped[bytes | None] = mapped_column(LargeBinary)
    params: Mapped[list["RequestParameter"]] = relationship(
        cascade="all, delete-orphan",
        lazy="raise",
        order_by="RequestParameter.position",
    )


Index(
    "ix_logged_requests_recent",
    LoggedRequest.created_at.desc(),
    LoggedRequest.id.desc(),
)
Index("uq_logged_requests_key_hash", LoggedRequest.key_hash, unique=True)


class RequestParameter(Base):
    __tablename__ = "request_parameters"

    request_id: Mapped[int] = mapped_column(
        ForeignKey("logged_requests.id", ondelete="CASCADE"), primary_key=True
    )
    position: Mapped[int] = mapped_column(Integer, primary_key=True)
    # PostgreSQL text cannot store a NUL character from a percent-encoded query.
    key: Mapped[bytes] = mapped_column(LargeBinary)
    value: Mapped[bytes] = mapped_column(LargeBinary)


class SqlJournal:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions = sessions

    async def append(
        self, params: Params, identity: JournalIdentity | None = None
    ) -> None:
        try:
            async with self.sessions.begin() as session:
                entry_id = await self._insert_entry(session, identity)
                if entry_id is not None and params:
                    await session.execute(
                        insert(RequestParameter),
                        [
                            {
                                "request_id": entry_id,
                                "position": position,
                                "key": key.encode(),
                                "value": value.encode(),
                            }
                            for position, (key, value) in enumerate(params)
                        ],
                    )
        except (SQLAlchemyError, OSError) as exc:
            raise JournalUnavailable("Could not write request journal") from exc

    @staticmethod
    async def _insert_entry(
        session: AsyncSession, identity: JournalIdentity | None
    ) -> int | None:
        dialect = session.get_bind().dialect.name
        insert_entry = sqlite_insert if dialect == "sqlite" else pg_insert
        statement = (
            insert_entry(LoggedRequest)
            .values(
                created_at=datetime.now(UTC),
                key_hash=identity.key_hash if identity else None,
                query_hash=identity.query_hash if identity else None,
            )
            .on_conflict_do_nothing(index_elements=[LoggedRequest.key_hash])
            .returning(LoggedRequest.id)
        )
        entry_id = await session.scalar(statement)
        if entry_id is not None:
            return entry_id
        if identity is None:
            raise JournalUnavailable("The journal insert returned no row")

        stored_hash = await session.scalar(
            select(LoggedRequest.query_hash).where(
                LoggedRequest.key_hash == identity.key_hash
            )
        )
        if stored_hash is None:
            raise JournalUnavailable("Could not read the existing idempotency record")
        if stored_hash != identity.query_hash:
            raise JournalConflict("Idempotency key already used for another query")
        return None

    async def page(
        self, limit: int, offset: int, cursor: JournalCursor | None = None
    ) -> list[JournalEntry]:
        if offset > 2**63 - 1:
            return []
        query = (
            select(LoggedRequest)
            .options(selectinload(LoggedRequest.params))
            .order_by(LoggedRequest.created_at.desc(), LoggedRequest.id.desc())
            .limit(limit)
            .offset(offset)
        )
        if cursor is not None:
            query = query.where(
                tuple_(LoggedRequest.created_at, LoggedRequest.id)
                < tuple_(
                    literal(cursor.created_at, DateTime(timezone=True)),
                    literal(cursor.id, BigInteger()),
                )
            )
        try:
            async with self.sessions() as session:
                return [
                    JournalEntry(
                        id=row.id,
                        created_at=(
                            row.created_at.astimezone(UTC)
                            if row.created_at.tzinfo
                            else row.created_at.replace(tzinfo=UTC)
                        ),
                        params=[(p.key.decode(), p.value.decode()) for p in row.params],
                    )
                    for row in await session.scalars(query)
                ]
        except (SQLAlchemyError, OSError) as exc:
            raise JournalUnavailable("Could not read request journal") from exc

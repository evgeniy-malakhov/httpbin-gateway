import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import NoReturn, Protocol, cast

type Json = None | bool | int | float | str | list[Json] | dict[str, Json]
type Params = Sequence[tuple[str, str]]


class UpstreamError(Exception):
    pass


class UpstreamTimeout(UpstreamError):
    pass


class InvalidJson(Exception):
    pass


class JournalUnavailable(Exception):
    pass


@dataclass(frozen=True)
class JournalCursor:
    created_at: datetime
    id: int


@dataclass(frozen=True)
class JournalIdentity:
    key_hash: bytes
    query_hash: bytes


class JournalConflict(Exception):
    pass


@dataclass(frozen=True)
class JournalEntry:
    id: int
    created_at: datetime
    params: Params


@dataclass(frozen=True)
class ByteStream:
    chunks: AsyncIterator[bytes]
    close: Callable[[], Awaitable[None]]
    deadline: float


class Upstream(Protocol):
    async def get(self, query: bytes) -> bytes: ...

    async def post(self, body: bytes) -> bytes: ...

    async def html(self) -> str: ...

    async def stream(self, n: int) -> ByteStream: ...


class Journal(Protocol):
    async def append(
        self, params: Params, identity: JournalIdentity | None = None
    ) -> None: ...

    async def page(
        self, limit: int, offset: int, cursor: JournalCursor | None = None
    ) -> list[JournalEntry]: ...


def _invalid_number(value: str) -> NoReturn:
    raise ValueError(f"Invalid JSON number: {value}")


def _finite_float(value: str) -> float:
    number = float(value)
    if number in (float("inf"), float("-inf")):
        _invalid_number(value)
    return number


def _decode_json(body: bytes) -> Json:
    value = cast(
        Json,
        json.loads(body, parse_constant=_invalid_number, parse_float=_finite_float),
    )
    _validate_json(value)
    return value


def _validate_json(value: Json, depth: int = 0) -> None:
    if depth > 64:
        raise ValueError("JSON nesting exceeds 64 levels")
    if isinstance(value, str):
        # Reject unpaired surrogates before constructing a UTF-8 response.
        value.encode()
    elif isinstance(value, dict):
        for key, item in value.items():
            key.encode()
            _validate_json(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            _validate_json(item, depth + 1)


def _upstream_object(body: bytes) -> dict[str, Json]:
    try:
        value = _decode_json(body)
    except (ValueError, RecursionError) as exc:
        raise UpstreamError("Invalid JSON response") from exc
    if not isinstance(value, dict):
        raise UpstreamError("Expected a JSON object")
    return value


@dataclass(frozen=True)
class PostResult:
    form: Json
    origin: str


class Gateway:
    def __init__(self, upstream: Upstream, journal: Journal) -> None:
        self.upstream = upstream
        self.journal = journal

    async def get(
        self, query: bytes, params: Params, identity: JournalIdentity | None = None
    ) -> dict[str, Json]:
        result = _upstream_object(await self.upstream.get(query))
        result["patched"] = True
        await self.journal.append(params, identity)
        return result

    async def post(self, body: bytes) -> PostResult:
        try:
            _decode_json(body)
        except (ValueError, RecursionError) as exc:
            raise InvalidJson("Expected a valid JSON body") from exc
        result = _upstream_object(await self.upstream.post(body))
        origin = result.get("origin")
        if "json" not in result or not isinstance(origin, str):
            raise UpstreamError("Expected httpbin JSON and origin fields")
        return PostResult(form=result["json"], origin=origin)

    async def html(self) -> str:
        return re.sub(r"\bso\b", "#so#", await self.upstream.html())

    async def stream(self, n: int) -> ByteStream:
        return await self.upstream.stream(n)

    async def requests(
        self, limit: int, offset: int, cursor: JournalCursor | None = None
    ) -> list[JournalEntry]:
        return await self.journal.page(limit, offset, cursor)

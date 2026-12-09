import logging
from datetime import UTC, datetime, timedelta
from functools import partial
from hashlib import sha256
from typing import Annotated, Any, Literal, cast
from urllib.parse import urlencode

from fastapi import APIRouter, Depends, FastAPI, Header, Path, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, JsonValue
from starlette.exceptions import HTTPException

from gateway.application import (
    Gateway,
    InvalidJson,
    JournalConflict,
    JournalCursor,
    JournalIdentity,
    JournalUnavailable,
    UpstreamError,
)
from gateway.config import Settings
from gateway.http_limits import read_body
from gateway.streaming import BinaryResponse, upstream_error_response

logger = logging.getLogger(__name__)


class GetResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    patched: Literal[True]


class PostResponse(BaseModel):
    form: JsonValue
    origin: str


class RequestParameterResponse(BaseModel):
    key: str
    value: str


class JournalResponse(BaseModel):
    id: int
    created_at: datetime
    params: list[RequestParameterResponse]


class ErrorResponse(BaseModel):
    detail: str


def _gateway(request: Request) -> Gateway:
    return cast(Gateway, request.app.state.gateway)


def _error(status: int, detail: str) -> JSONResponse:
    return JSONResponse(ErrorResponse(detail=detail).model_dump(), status_code=status)


Service = Annotated[Gateway, Depends(_gateway)]
UPSTREAM_ERRORS: dict[int | str, dict[str, Any]] = {
    502: {"model": ErrorResponse},
    504: {"model": ErrorResponse},
}


def _parse_cursor(value: str) -> JournalCursor:
    try:
        timestamp, entry_id = value.rsplit("~", 1)
        created_at = datetime.fromisoformat(timestamp)
        id_ = int(entry_id)
        if created_at.utcoffset() != timedelta(0) or not 1 <= id_ < 2**63:
            raise ValueError("Cursor outside the supported range")
        return JournalCursor(created_at.astimezone(UTC), id_)
    except (ValueError, OverflowError) as exc:
        raise HTTPException(422, "Invalid journal cursor") from exc


def add_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(UpstreamError)
    async def upstream_error(request: Request, exc: UpstreamError) -> JSONResponse:
        return upstream_error_response(exc, request.scope["path"])

    @app.exception_handler(JournalUnavailable)
    async def journal_error(request: Request, exc: JournalUnavailable) -> JSONResponse:
        logger.error(
            "Journal error on %s (%s)",
            request.scope["path"],
            type(exc.__cause__).__name__,
        )
        return _error(503, "Request journal unavailable")

    @app.exception_handler(JournalConflict)
    async def journal_conflict(_: Request, exc: JournalConflict) -> JSONResponse:
        return _error(409, str(exc))

    @app.exception_handler(InvalidJson)
    async def invalid_json(_: Request, exc: InvalidJson) -> JSONResponse:
        return _error(422, str(exc))

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_: Request, exc: RequestValidationError) -> JSONResponse:
        errors = (
            f"{'.'.join(map(str, error['loc']))}: {error['msg']}"
            for error in exc.errors()
        )
        return _error(422, "; ".join(errors))

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, exc: HTTPException) -> JSONResponse:
        response = _error(exc.status_code, str(exc.detail))
        if exc.headers:
            response.headers.update(exc.headers)
        return response


def create_router(config: Settings) -> APIRouter:
    router = APIRouter(
        responses={414: {"model": ErrorResponse}, 503: {"model": ErrorResponse}}
    )

    @router.get(
        "/get",
        responses={
            **UPSTREAM_ERRORS,
            409: {"model": ErrorResponse},
            422: {"model": ErrorResponse},
            503: {"model": ErrorResponse},
        },
    )
    async def proxy_get(
        request: Request,
        gateway: Service,
        idempotency_key: Annotated[
            str | None, Header(max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")
        ] = None,
    ) -> GetResponse:
        if len(request.headers.getlist("idempotency-key")) > 1:
            raise HTTPException(422, "Use a single Idempotency-Key header")
        query: bytes = request.scope["query_string"]
        params = request.query_params.multi_items()
        if len(params) > 128:
            raise HTTPException(422, "Too many query parameters")
        identity = (
            JournalIdentity(
                sha256(idempotency_key.encode()).digest(), sha256(query).digest()
            )
            if idempotency_key is not None
            else None
        )
        result = await gateway.get(query, params, identity)
        return GetResponse.model_validate(result)

    @router.post(
        "/post",
        responses={
            **UPSTREAM_ERRORS,
            408: {"model": ErrorResponse},
            413: {"model": ErrorResponse},
            422: {"model": ErrorResponse},
        },
        openapi_extra={
            "requestBody": {
                "required": True,
                "content": {"application/json": {"schema": {}}},
            }
        },
    )
    async def proxy_post(request: Request, gateway: Service) -> PostResponse:
        body = await read_body(request, config.max_request_bytes, config.upload_timeout)
        result = await gateway.post(body)
        return PostResponse.model_validate(
            {"form": result.form, "origin": result.origin}
        )

    @router.get("/html", response_class=HTMLResponse, responses=UPSTREAM_ERRORS)
    async def proxy_html(gateway: Service) -> HTMLResponse:
        return HTMLResponse(
            await gateway.html(),
            headers={
                "Content-Security-Policy": "sandbox; default-src 'none'",
                "X-Content-Type-Options": "nosniff",
            },
        )

    @router.get(
        "/stream/{n}",
        status_code=200,
        response_class=BinaryResponse,
        responses={
            **UPSTREAM_ERRORS,
            200: {
                "content": {
                    "application/octet-stream": {
                        "schema": {"type": "string", "format": "binary"}
                    }
                }
            },
            422: {"model": ErrorResponse},
        },
    )
    async def proxy_stream(
        n: Annotated[int, Path(ge=1, le=65_536)], gateway: Service
    ) -> BinaryResponse:
        return BinaryResponse(partial(gateway.stream, n))

    @router.get(
        "/requests",
        responses={
            422: {"model": ErrorResponse},
            503: {"model": ErrorResponse},
        },
    )
    async def list_requests(
        request: Request,
        response: Response,
        gateway: Service,
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
        offset: Annotated[int, Query(ge=0)] = 0,
        cursor: Annotated[str | None, Query(max_length=96)] = None,
    ) -> list[JournalResponse]:
        if cursor is not None and offset:
            raise HTTPException(422, "Use either cursor or offset")
        after = _parse_cursor(cursor) if cursor is not None else None
        entries = await gateway.requests(limit + 1, offset, after)
        if len(entries) > limit:
            last = entries[limit - 1]
            query = urlencode(
                {"limit": limit, "cursor": f"{last.created_at.isoformat()}~{last.id}"}
            )
            path = request.url_for("list_requests").path
            response.headers["Link"] = f'<{path}?{query}>; rel="next"'
        return [
            JournalResponse(
                id=entry.id,
                created_at=entry.created_at,
                params=[
                    RequestParameterResponse(key=key, value=value)
                    for key, value in entry.params
                ],
            )
            for entry in entries[:limit]
        ]

    return router

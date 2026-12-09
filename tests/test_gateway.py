import asyncio
import json
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Literal

import httpx
import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from starlette.types import Message, Scope

from gateway.config import Settings
from gateway.main import create_app


@pytest_asyncio.fixture
async def settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    database_url = f"sqlite+aiosqlite:///{(tmp_path / 'journal.db').as_posix()}"
    monkeypatch.setenv("DATABASE_URL", database_url)
    await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")
    return Settings("http://upstream", database_url)


@pytest.fixture
def make_app(settings: Settings) -> Callable[[httpx.MockTransport], FastAPI]:
    def factory(transport: httpx.MockTransport) -> FastAPI:
        return create_app(settings, transport=transport)

    return factory


@pytest_asyncio.fixture
async def client(
    make_app: Callable[[httpx.MockTransport], FastAPI],
) -> AsyncIterator[httpx.AsyncClient]:
    def upstream(request: httpx.Request) -> httpx.Response:
        match request.url.path:
            case "/get":
                assert request.method == "GET"
                return httpx.Response(
                    200,
                    json={
                        "upstream_query": request.url.query.decode(),
                        "patched": False,
                    },
                )
            case "/post":
                assert request.method == "POST"
                assert request.headers["content-type"] == "application/json"
                return httpx.Response(
                    200,
                    json={
                        "form": {},
                        "json": json.loads(request.content),
                        "origin": "203.0.113.5",
                    },
                )
            case "/html":
                return httpx.Response(
                    200,
                    content=b"<p>so, also so. So</p>",
                    headers={"Content-Type": "text/html", "Content-Length": "20"},
                )
            case _:
                raise AssertionError(f"Unexpected upstream request: {request.url}")

    app = make_app(httpx.MockTransport(upstream))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gateway"
        ) as gateway:
            yield gateway


@pytest.mark.asyncio
async def test_get_forwards_raw_query_and_patches_json(
    client: httpx.AsyncClient,
) -> None:
    response = await client.get("/get?foo=bar&gap=%20&foo=baz")
    assert response.status_code == 200
    assert response.json() == {
        "upstream_query": "foo=bar&gap=%20&foo=baz",
        "patched": True,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body", [b'{"foo":"bar"}', b"[1,2]", b'"foo"', b"null", b"false"]
)
async def test_post_echoes_json_value(client: httpx.AsyncClient, body: bytes) -> None:
    response = await client.post("/post", content=body)
    assert response.status_code == 200
    assert response.json() == {"form": json.loads(body), "origin": "203.0.113.5"}


@pytest.mark.asyncio
async def test_post_rejects_invalid_json(client: httpx.AsyncClient) -> None:
    response = await client.post("/post", content=b"NaN")
    assert response.status_code == 422
    assert response.json() == {"detail": "Expected a valid JSON body"}


@pytest.mark.asyncio
async def test_html_patches_whole_words_and_updates_length(
    client: httpx.AsyncClient,
) -> None:
    response = await client.get("/html")
    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"
    assert response.text == "<p>#so#, also #so#. So</p>"
    assert int(response.headers["content-length"]) == len(response.content)


@pytest.mark.asyncio
async def test_openapi_documents_binary_response(client: httpx.AsyncClient) -> None:
    schema = (await client.get("/openapi.json")).json()
    stream = schema["paths"]["/stream/{n}"]["get"]["responses"]["200"]["content"]
    assert stream["application/octet-stream"]["schema"]["format"] == "binary"


@pytest.mark.asyncio
async def test_journal_preserves_parameter_order_and_paginates(
    client: httpx.AsyncClient,
) -> None:
    assert (await client.get("/get?foo=bar&empty=&foo=baz&nul=%00")).status_code == 200
    assert (await client.get("/get")).status_code == 200

    recent = await client.get("/requests?limit=1")
    assert recent.status_code == 200
    (newest,) = recent.json()
    assert newest["params"] == []

    older = await client.get("/requests?limit=1&offset=1")
    assert older.status_code == 200
    (oldest,) = older.json()
    assert newest["id"] > oldest["id"]
    assert oldest["created_at"].endswith("Z")
    assert oldest["params"] == [
        {"key": "foo", "value": "bar"},
        {"key": "empty", "value": ""},
        {"key": "foo", "value": "baz"},
        {"key": "nul", "value": "\x00"},
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mode", "status"),
    [("connect", 502), ("timeout", 504), ("status", 502), ("json", 502)],
)
async def test_upstream_failure_does_not_log_request(
    make_app: Callable[[httpx.MockTransport], FastAPI], mode: str, status: int
) -> None:
    def upstream(request: httpx.Request) -> httpx.Response:
        if mode == "connect":
            raise httpx.ConnectError("offline", request=request)
        if mode == "timeout":
            raise httpx.ReadTimeout("too slow", request=request)
        if mode == "status":
            return httpx.Response(503)
        return httpx.Response(200, content=b"this is not JSON")

    app = make_app(httpx.MockTransport(upstream))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gateway"
        ) as client:
            response = await client.get("/get")
            assert response.status_code == status
            assert set(response.json()) == {"detail"}
            assert (await client.get("/requests")).json() == []


class PausedBody(httpx.AsyncByteStream):
    def __init__(
        self,
        *,
        timeout_before_first_byte: bool = False,
        pause_before_first: bool = False,
    ) -> None:
        self.read_started = asyncio.Event()
        self.release = asyncio.Event()
        self.closed = asyncio.Event()
        self.finished = False
        self.timeout_before_first_byte = timeout_before_first_byte
        self.pause_before_first = pause_before_first

    async def __aiter__(self) -> AsyncIterator[bytes]:
        self.read_started.set()
        if self.timeout_before_first_byte:
            raise httpx.ReadTimeout("too slow")
        if self.pause_before_first:
            await self.release.wait()
        yield b"one"
        await self.release.wait()
        yield b"two"
        self.finished = True

    async def aclose(self) -> None:
        self.closed.set()


@pytest.mark.asyncio
@pytest.mark.parametrize("spec_version", ["2.3", "2.4"])
@pytest.mark.parametrize(
    "action", ["continue", "disconnect", "disconnect-before-headers"]
)
async def test_stream_sends_first_bytes_while_upstream_is_paused(
    make_app: Callable[[httpx.MockTransport], FastAPI],
    action: Literal["continue", "disconnect", "disconnect-before-headers"],
    spec_version: str,
) -> None:
    early_disconnect = action == "disconnect-before-headers"
    body = PausedBody(pause_before_first=early_disconnect)

    def upstream(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/stream-bytes/6"
        return httpx.Response(200, stream=body)

    app = make_app(httpx.MockTransport(upstream))
    disconnect = asyncio.Event()
    messages: asyncio.Queue[Message] = asyncio.Queue()
    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec_version},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/stream/6",
        "query_string": b"",
        "headers": [],
    }

    async def receive() -> Message:
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async with app.router.lifespan_context(app):
        async with asyncio.timeout(2):
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(app(scope, receive, messages.put))
                await body.read_started.wait()
                if not early_disconnect:
                    start = await messages.get()
                    assert start["status"] == 200
                    assert (b"content-type", b"application/octet-stream") in start[
                        "headers"
                    ]
                    assert (await messages.get())["body"] == b"one"
                assert not body.finished
                if action == "continue":
                    body.release.set()
                    assert (await messages.get())["body"] == b"two"
                    assert not (await messages.get())["more_body"]
                else:
                    disconnect.set()
                    await body.closed.wait()
                    assert not body.finished
                    assert messages.empty()
    assert body.closed.is_set()


@pytest.mark.asyncio
async def test_stream_timeout_before_first_byte_returns_504(
    make_app: Callable[[httpx.MockTransport], FastAPI],
) -> None:
    body = PausedBody(timeout_before_first_byte=True)
    app = make_app(httpx.MockTransport(lambda _: httpx.Response(200, stream=body)))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gateway"
        ) as client:
            response = await client.get("/stream/6")
    assert response.status_code == 504
    assert response.json() == {"detail": "Upstream timed out"}
    assert body.closed.is_set()


@asynccontextmanager
async def limited_client(
    settings: Settings,
    upstream: (
        Callable[[httpx.Request], httpx.Response]
        | Callable[[httpx.Request], Coroutine[None, None, httpx.Response]]
    ),
    *,
    raise_app_exceptions: bool = True,
    root_path: str = "",
) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(settings, transport=httpx.MockTransport(upstream))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(
            app=app, raise_app_exceptions=raise_app_exceptions, root_path=root_path
        )
        async with httpx.AsyncClient(
            transport=transport, base_url="http://gateway"
        ) as c:
            yield c


@pytest.mark.asyncio
async def test_request_limits_apply_with_and_without_content_length(
    settings: Settings,
) -> None:
    def upstream(request: httpx.Request) -> httpx.Response:
        raise AssertionError("Oversized bodies must never reach upstream")

    async def chunks() -> AsyncIterator[bytes]:
        yield b'"abcd'
        yield b'efgh"'

    async with limited_client(replace(settings, max_request_bytes=8), upstream) as c:
        assert (await c.post("/post", content=b'"1234567"')).status_code == 413
        assert (await c.post("/post", content=chunks())).status_code == 413
        assert (await c.get("/get?x=" + "a" * 8192)).status_code == 414
        assert (await c.get("/get?" + "&".join(["x=1"] * 129))).status_code == 422


@pytest.mark.asyncio
async def test_body_upload_has_total_deadline(settings: Settings) -> None:
    def upstream(request: httpx.Request) -> httpx.Response:
        raise AssertionError("Incomplete bodies must never reach upstream")

    async def chunks() -> AsyncIterator[bytes]:
        yield b"["
        await asyncio.Event().wait()

    async with limited_client(replace(settings, upload_timeout=0.05), upstream) as c:
        async with asyncio.timeout(2):
            assert (await c.post("/post", content=chunks())).status_code == 408


@pytest.mark.asyncio
async def test_bounded_upstream_body_closes_without_draining(
    settings: Settings,
) -> None:
    body = PausedBody()
    body.release.set()

    def upstream(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=body)

    async with limited_client(replace(settings, max_upstream_bytes=4), upstream) as c:
        assert (await c.get("/html")).status_code == 502
    assert body.closed.is_set()
    assert not body.finished


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "headers"),
    [
        ("/html", {"Content-Encoding": "gzip"}),
        ("/stream/6", {"Content-Length": "3"}),
    ],
)
async def test_invalid_upstream_headers_close_before_streaming(
    settings: Settings, path: str, headers: dict[str, str]
) -> None:
    body = PausedBody()

    def upstream(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=body, headers=headers)

    async with limited_client(settings, upstream) as c:
        assert (await c.get(path)).status_code == 502
    assert body.closed.is_set()
    assert not body.finished


@pytest.mark.asyncio
async def test_json_depth_limit_applies_before_forwarding(
    client: httpx.AsyncClient,
) -> None:
    body = b"[" * 65 + b"0" + b"]" * 65
    assert (await client.post("/post", content=body)).status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize(("started", "status"), [(False, 504), (True, 200)])
async def test_upstream_total_deadline_closes_stream(
    settings: Settings, started: bool, status: int
) -> None:
    body = PausedBody()

    async def upstream(_: httpx.Request) -> httpx.Response:
        if not started:
            await body.release.wait()
        return httpx.Response(200, stream=body)

    async with limited_client(
        replace(settings, upstream_deadline=0.05), upstream, raise_app_exceptions=False
    ) as c:
        async with asyncio.timeout(2):
            response = await c.get("/stream/6")
    assert response.status_code == status
    if started:
        assert response.content == b"one"
        assert body.closed.is_set()


@pytest.mark.asyncio
async def test_gateway_rejects_overload_and_releases_capacity(
    settings: Settings,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def upstream(_: httpx.Request) -> httpx.Response:
        entered.set()
        await release.wait()
        return httpx.Response(200, text="so")

    async with limited_client(replace(settings, max_in_flight=1), upstream) as c:
        async with asyncio.timeout(2):
            async with asyncio.TaskGroup() as tasks:
                first = tasks.create_task(c.get("/html"))
                await entered.wait()
                overload = await c.get("/html")
                assert overload.status_code == 503
                assert overload.headers["Retry-After"] == "1"
                release.set()
            assert first.result().text == "#so#"
            assert (await c.get("/html")).status_code == 200


@pytest.mark.asyncio
async def test_idempotency_is_atomic_under_concurrent_retries(
    client: httpx.AsyncClient,
) -> None:
    headers = {"Idempotency-Key": "same-operation"}
    async with asyncio.timeout(5):
        results = await asyncio.gather(
            *(client.get("/get?only=once", headers=headers) for _ in range(12))
        )
    assert all(response.status_code == 200 for response in results)
    conflict = await client.get("/get?different=operation", headers=headers)
    assert conflict.status_code == 409
    (entry,) = (await client.get("/requests")).json()
    assert entry["params"] == [{"key": "only", "value": "once"}]


@pytest.mark.asyncio
async def test_cursor_does_not_shift_when_new_entries_arrive(
    client: httpx.AsyncClient,
) -> None:
    for value in ("first", "second", "third"):
        assert (await client.get(f"/get?value={value}")).status_code == 200

    page = await client.get("/requests?limit=1")
    assert page.json()[0]["params"] == [{"key": "value", "value": "third"}]
    assert (await client.get("/get?value=new")).status_code == 200

    second_page = await client.get(page.links["next"]["url"])
    assert second_page.json()[0]["params"] == [{"key": "value", "value": "second"}]
    final_page = await client.get(second_page.links["next"]["url"])
    assert final_page.json()[0]["params"] == [{"key": "value", "value": "first"}]
    assert "Link" not in final_page.headers
    assert (await client.get("/requests?cursor=invalid")).status_code == 422


@pytest.mark.asyncio
async def test_pagination_link_preserves_mount_prefix(settings: Settings) -> None:
    def upstream(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    async with limited_client(settings, upstream, root_path="/gateway") as client:
        for value in ("older", "newer"):
            (await client.get(f"/gateway/get?value={value}")).raise_for_status()
        response = await client.get("/gateway/requests?limit=1")
        link = response.links["next"]["url"]
        assert link.startswith("/gateway/requests?")
        older = await client.get(link)
        assert older.json()[0]["params"] == [{"key": "value", "value": "older"}]


@pytest.mark.asyncio
async def test_duplicate_idempotency_headers_are_rejected(
    client: httpx.AsyncClient,
) -> None:
    response = await client.get(
        "/get", headers=[("Idempotency-Key", "first"), ("Idempotency-Key", "second")]
    )
    assert response.status_code == 422
    assert (await client.get("/requests")).json() == []


@pytest.mark.asyncio
async def test_invalid_upstream_configuration_fails_during_startup(
    settings: Settings,
) -> None:
    app = create_app(replace(settings, upstream_url="ftp://upstream"))
    with pytest.raises(ValueError, match="HTTP\\(S\\) base URL"):
        async with app.router.lifespan_context(app):
            pytest.fail("Invalid upstream was accepted")

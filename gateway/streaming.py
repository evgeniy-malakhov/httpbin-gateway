import logging
from collections.abc import Awaitable, Callable

import anyio
from starlette.responses import JSONResponse, Response
from starlette.types import Receive, Scope, Send

from gateway.application import ByteStream, UpstreamError, UpstreamTimeout

logger = logging.getLogger(__name__)


def upstream_error_response(error: UpstreamError, path: str) -> JSONResponse:
    logger.warning("Upstream error on %s: %s", path, error)
    if isinstance(error, UpstreamTimeout):
        return JSONResponse({"detail": "Upstream timed out"}, status_code=504)
    return JSONResponse({"detail": "Upstream request failed"}, status_code=502)


async def _cancel_on_disconnect(
    receive: Receive, cancel_scope: anyio.CancelScope
) -> None:
    while True:
        if (await receive())["type"] == "http.disconnect":
            cancel_scope.cancel()
            return


class BinaryResponse(Response):
    media_type = "application/octet-stream"

    def __init__(self, open_stream: Callable[[], Awaitable[ByteStream]]) -> None:
        super().__init__()
        del self.headers["Content-Length"]
        self.open_stream = open_stream

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        # The watcher owns receive() from before the upstream request until the
        # response ends, so early and midstream disconnects use the same path.
        async with anyio.create_task_group() as group:
            group.start_soon(_cancel_on_disconnect, receive, group.cancel_scope)
            try:
                await self._send_stream(scope, receive, send)
            finally:
                group.cancel_scope.cancel()

    async def _send_stream(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            stream = await self.open_stream()
        except UpstreamError as error:
            await upstream_error_response(error, scope["path"])(scope, receive, send)
            return

        try:
            remaining = stream.deadline - anyio.current_time()
            if remaining <= 0:
                expired = UpstreamTimeout("Deadline expired before response headers")
                await upstream_error_response(expired, scope["path"])(
                    scope, receive, send
                )
                return
            with anyio.fail_after(remaining):
                await send(
                    {
                        "type": "http.response.start",
                        "status": self.status_code,
                        "headers": self.raw_headers,
                    }
                )
                async for chunk in stream.chunks:
                    await send(
                        {"type": "http.response.body", "body": chunk, "more_body": True}
                    )
                await send(
                    {"type": "http.response.body", "body": b"", "more_body": False}
                )
        finally:
            with anyio.CancelScope(shield=True):
                await stream.close()

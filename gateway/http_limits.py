import anyio
from fastapi import HTTPException, Request
from starlette.datastructures import MutableHeaders
from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send


class RequestLimits:
    def __init__(self, app: ASGIApp, max_in_flight: int, write_timeout: float) -> None:
        self.app = app
        self.capacity = anyio.CapacityLimiter(max_in_flight)
        self.write_timeout = write_timeout

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        if len(scope["query_string"]) > 8192:
            await JSONResponse({"detail": "Query string too long"}, status_code=414)(
                scope, receive, send
            )
            return
        try:
            self.capacity.acquire_nowait()
        except anyio.WouldBlock:
            await JSONResponse(
                {"detail": "Gateway capacity exceeded"},
                status_code=503,
                headers={"Retry-After": "1", "Cache-Control": "no-store"},
            )(scope, receive, send)
            return

        deadline: float | None = None

        async def send_response(message: Message) -> None:
            nonlocal deadline
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["Cache-Control"] = "no-store"
                deadline = anyio.current_time() + self.write_timeout
            if deadline is None:
                await send(message)
                return
            with anyio.fail_after(max(0, deadline - anyio.current_time())):
                await send(message)

        try:
            await self.app(scope, receive, send_response)
        finally:
            self.capacity.release()


async def read_body(request: Request, max_bytes: int, timeout: float) -> bytes:
    length = request.headers.get("content-length")
    if length is not None:
        try:
            declared = int(length)
        except ValueError as exc:
            raise HTTPException(400, "Invalid Content-Length") from exc
        if declared < 0:
            raise HTTPException(400, "Invalid Content-Length")
        if declared > max_bytes:
            raise HTTPException(413, "Request body exceeds the size limit")

    data = bytearray()
    try:
        with anyio.fail_after(timeout):
            async for chunk in request.stream():
                if len(data) + len(chunk) > max_bytes:
                    raise HTTPException(413, "Request body exceeds the size limit")
                data.extend(chunk)
    except TimeoutError as exc:
        raise HTTPException(408, "Request body timed out") from exc
    except ClientDisconnect as exc:
        raise HTTPException(400, "Request body was interrupted") from exc
    return bytes(data)

import logging
from collections.abc import AsyncIterator
from http.cookiejar import Cookie, CookieJar, DefaultCookiePolicy

import anyio
import httpx

from gateway.application import ByteStream, UpstreamError, UpstreamTimeout

logger = logging.getLogger(__name__)


class StatelessCookies(DefaultCookiePolicy):
    def set_ok(self, cookie: Cookie, request: object) -> bool:
        return False


def upstream_client(
    url: str, transport: httpx.AsyncBaseTransport | None = None
) -> httpx.AsyncClient:
    try:
        base_url = httpx.URL(url)
    except httpx.InvalidURL:
        raise ValueError("Invalid UPSTREAM_URL") from None
    if (
        base_url.scheme not in {"http", "https"}
        or not base_url.host
        or base_url.query
        or base_url.fragment
    ):
        raise ValueError("UPSTREAM_URL must be an HTTP(S) base URL")
    return httpx.AsyncClient(
        base_url=base_url,
        timeout=httpx.Timeout(5.0, connect=2.0, pool=1.0),
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
        cookies=CookieJar(policy=StatelessCookies()),
        headers={"Accept-Encoding": "identity"},
        trust_env=False,
        transport=transport,
    )


class Httpbin:
    def __init__(
        self, client: httpx.AsyncClient, max_body_bytes: int, deadline: float
    ) -> None:
        self.client = client
        self.max_body_bytes = max_body_bytes
        self.deadline = deadline

    @staticmethod
    def _check(response: httpx.Response, max_bytes: int) -> int | None:
        if not response.is_success:
            raise UpstreamError(f"Upstream returned {response.status_code}")
        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
            raise UpstreamError("Upstream returned an unexpected content encoding")
        length = response.headers.get("Content-Length")
        if length is None:
            return None
        try:
            declared_size = int(length)
        except ValueError as exc:
            raise UpstreamError("Invalid upstream content length") from exc
        if not 0 <= declared_size <= max_bytes:
            raise UpstreamError("Upstream response exceeds the size limit")
        return declared_size

    @staticmethod
    async def _close(response: httpx.Response) -> None:
        with anyio.CancelScope(shield=True):
            await response.aclose()

    async def _read(
        self, method: str, url: httpx.URL, body: bytes | None = None
    ) -> tuple[bytes, str]:
        headers = {"Content-Type": "application/json"} if body is not None else None
        request = self.client.build_request(method, url, content=body, headers=headers)
        response: httpx.Response | None = None
        try:
            with anyio.fail_after(self.deadline):
                response = await self.client.send(request, stream=True)
                self._check(response, self.max_body_bytes)
                data = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(data) + len(chunk) > self.max_body_bytes:
                        raise UpstreamError("Upstream response exceeds the size limit")
                    data.extend(chunk)
                return bytes(data), response.encoding or "utf-8"
        except (httpx.TimeoutException, TimeoutError) as exc:
            raise UpstreamTimeout("Upstream timed out") from exc
        except httpx.RequestError as exc:
            raise UpstreamError("Upstream request failed") from exc
        finally:
            if response is not None:
                await self._close(response)

    async def get(self, query: bytes) -> bytes:
        url = httpx.URL("get").copy_with(query=query or None)
        data, _ = await self._read("GET", url)
        return data

    async def post(self, body: bytes) -> bytes:
        data, _ = await self._read("POST", httpx.URL("post"), body)
        return data

    async def html(self) -> str:
        data, encoding = await self._read("GET", httpx.URL("html"))
        try:
            return data.decode(encoding)
        except (UnicodeError, LookupError) as exc:
            raise UpstreamError("Invalid upstream HTML encoding") from exc

    async def stream(self, n: int) -> ByteStream:
        request = self.client.build_request("GET", f"stream-bytes/{n}")
        response: httpx.Response | None = None
        deadline = anyio.current_time() + self.deadline
        ready = False
        try:
            with anyio.fail_after(self.deadline):
                response = await self.client.send(request, stream=True)
                length = self._check(response, n)
                if length is not None and length != n:
                    raise UpstreamError("Upstream byte count does not match request")
                chunks = response.aiter_bytes()
                first = await anext(chunks, b"")
                if not 0 < len(first) <= n:
                    raise UpstreamError("Invalid upstream byte stream")
                ready = True
        except (httpx.TimeoutException, TimeoutError) as exc:
            raise UpstreamTimeout("Upstream timed out before streaming") from exc
        except httpx.RequestError as exc:
            raise UpstreamError("Upstream failed before streaming") from exc
        finally:
            if response is not None and not ready:
                await self._close(response)

        async def stream_chunks() -> AsyncIterator[bytes]:
            total = len(first)
            yield first
            try:
                async for chunk in chunks:
                    total += len(chunk)
                    if total > n:
                        raise RuntimeError("Upstream sent too many bytes")
                    yield chunk
                if total != n:
                    raise RuntimeError("Upstream stream ended early")
            except (httpx.RequestError, RuntimeError):
                logger.warning("Upstream connection failed during streaming")
                raise

        return ByteStream(stream_chunks(), response.aclose, deadline)

# Asynchronous httpbin Gateway

The FastAPI gateway processes JSON and HTML, streams bytes to clients, and records successful `GET /get` requests in PostgreSQL.

## Running the gateway

```bash
docker compose up --build
```

Compose starts PostgreSQL and httpbin, applies Alembic migrations, and serves the API on `127.0.0.1:8000`. The interactive API documentation is available at `http://127.0.0.1:8000/docs`. Compose uses a pinned PSF httpbin image at `http://httpbin:8080` by default. Set `UPSTREAM_URL` before startup to use a different upstream. When running the Python process directly, configure `UPSTREAM_URL` and `DATABASE_URL` as needed. The gateway container disables raw access logs because request URLs can contain query values.

## Example requests

```bash
curl -fsS 'http://127.0.0.1:8000/get?foo=bar&hello=world&foo=baz'
curl -fsS -H 'Content-Type: application/json' -d '{"foo":"bar"}' http://127.0.0.1:8000/post
curl -fsS http://127.0.0.1:8000/html
curl -fsS --no-buffer http://127.0.0.1:8000/stream/24000 --output stream.bin
curl -fsS 'http://127.0.0.1:8000/requests?limit=20&offset=0'
```

`/post` accepts any JSON value. The gateway's `form` field contains the value that httpbin echoed in its `json` field. An upstream error during streaming ends the transfer. If the error occurs before streaming begins, the gateway returns a JSON response containing `detail` with status `502` or `504`. If the request journal is unavailable, the gateway returns `503`.

## Journal retries and pagination

- To retry a `GET /get` safely, send the same `Idempotency-Key` header and the same raw query string. A unique index ensures one journal entry even if requests arrive concurrently. The gateway still calls httpbin for each request. Reusing a key with a different query returns `409` after a successful upstream response. A request without a key creates a journal entry on each success.
- Pass `limit` to `GET /requests` and follow the response's `Link` header with `rel="next"`. The link uses a cursor and keeps the next page anchored when newer entries arrive. The original `offset` parameter remains available for compatibility. A cursor traverses the live journal, so a late commit can still become visible between pages.

## Resource limits

| Environment variable | Default | What it controls |
| --- | ---: | --- |
| `MAX_IN_FLIGHT` | 64 | Concurrent HTTP requests per process. Extra requests receive `503` with `Retry-After`. |
| `MAX_REQUEST_BYTES` | 262144 | Maximum POST body size, including chunked uploads. Larger bodies receive `413`. |
| `MAX_UPSTREAM_BYTES` | 1048576 | Maximum buffered upstream body size for JSON and HTML. Larger responses receive `502`. |
| `UPLOAD_TIMEOUT` | 10 s | Time to read a POST body. Expiration returns `408`. |
| `UPSTREAM_DEADLINE` | 15 s | Total upstream request time, including delivery for binary streams. |
| `WRITE_TIMEOUT` | 15 s | Time to send a response after starting its headers. |

The gateway also limits query strings to 8 KiB, /get to 128 query parameters, and JSON nesting to 64 levels. The upstream must honor `Accept-Encoding: identity`. It must produce exactly the requested number of bytes for a binary stream. An invalid stream detected after the headers closes the transfer. PostgreSQL connections, pool acquisition, and statements have separate timeouts. The journal has no automatic expiration and is exposed on the local Compose endpoint.

## Tests and code checks

Use `uv` and Python 3.12. If Python 3.12 is missing, `uv` downloads it.

```bash
uv sync --locked --python 3.12
uv run pytest --cov=gateway --cov-report=term-missing
uv run flake8 gateway migrations tests
uv run black --check gateway migrations tests
uv run mypy
```

The tests use controlled upstream responses and a temporary SQLite database. The streaming tests consume ASGI messages as they arrive and verify cleanup when a client disconnects. Once Compose is running, the `curl` examples verify integration with PostgreSQL and the httpbin container.

## Project structure

- `gateway/application.py` defines the application rules and the interfaces for the upstream service and the request journal.
- `gateway/main.py` wires the application to its adapters and manages the resource lifecycle.
- `gateway/api.py` defines the FastAPI routes, response schemas, and error handlers.
- `gateway/streaming.py` handles client disconnects and owns stream cleanup.
- `gateway/upstream.py` and `gateway/journal.py` implement the HTTPX and SQLAlchemy adapters.
- `gateway/http_limits.py` enforces request capacity, upload size, and response write limits.
- `migrations/` defines the journal schema and indexes.

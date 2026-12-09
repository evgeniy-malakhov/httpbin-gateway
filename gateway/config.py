from dataclasses import dataclass
from math import isfinite
from os import getenv

DEFAULT_DATABASE_URL = "postgresql+asyncpg://gateway:gateway@localhost:5432/gateway"


@dataclass(frozen=True)
class Settings:
    upstream_url: str
    database_url: str
    max_in_flight: int = 64
    max_request_bytes: int = 256 * 1024
    max_upstream_bytes: int = 1024 * 1024
    upload_timeout: float = 10.0
    upstream_deadline: float = 15.0
    write_timeout: float = 15.0

    def __post_init__(self) -> None:
        for name in (
            "max_in_flight",
            "max_request_bytes",
            "max_upstream_bytes",
            "upload_timeout",
            "upstream_deadline",
            "write_timeout",
        ):
            value = getattr(self, name)
            if not isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be finite and positive")

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            upstream_url=getenv("UPSTREAM_URL", "http://localhost:8081"),
            database_url=getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
            max_in_flight=int(getenv("MAX_IN_FLIGHT", "64")),
            max_request_bytes=int(getenv("MAX_REQUEST_BYTES", "262144")),
            max_upstream_bytes=int(getenv("MAX_UPSTREAM_BYTES", "1048576")),
            upload_timeout=float(getenv("UPLOAD_TIMEOUT", "10")),
            upstream_deadline=float(getenv("UPSTREAM_DEADLINE", "15")),
            write_timeout=float(getenv("WRITE_TIMEOUT", "15")),
        )

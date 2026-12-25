"""Optional paginated HTTP/REST API source connector with resumable cursors."""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol, cast

from mini_marmaray.common.configuration.configuration import redact_mapping
from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sources.source import ISource

logger = logging.getLogger(__name__)

PaginationStyle = Literal["cursor", "offset", "page"]
AuthType = Literal["none", "bearer", "api_key_header", "api_key_query", "basic"]
TRANSIENT_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


class HttpResponseProtocol(Protocol):
    """Minimal HTTP response interface."""

    status_code: int
    headers: Mapping[str, str]

    def json(self) -> Any: ...


class HttpClientProtocol(Protocol):
    """Minimal HTTP client interface for httpx or test doubles."""

    def get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
    ) -> HttpResponseProtocol: ...


class HttpRetryError(RuntimeError):
    """Raised when transient HTTP failures exhaust retries."""


@dataclass(frozen=True)
class HttpAuthConfig:
    """Authentication settings loaded from config or environment."""

    auth_type: AuthType = "none"
    token: str | None = None
    header_name: str = "X-API-Key"
    query_param: str = "api_key"
    username: str | None = None
    password: str | None = None

    @classmethod
    def from_env(cls) -> HttpAuthConfig:
        raw_type: str = os.getenv("HTTP_AUTH_TYPE", "none").strip().lower()
        supported_auth_types: dict[str, AuthType] = {
            "none": "none",
            "bearer": "bearer",
            "api_key_header": "api_key_header",
            "api_key_query": "api_key_query",
            "basic": "basic",
        }
        auth_type = supported_auth_types.get(raw_type, "none")
        return cls(
            auth_type=auth_type,
            token=os.getenv("HTTP_AUTH_TOKEN") or os.getenv("HTTP_API_KEY"),
            header_name=os.getenv("HTTP_API_KEY_HEADER", "X-API-Key"),
            query_param=os.getenv("HTTP_API_KEY_QUERY_PARAM", "api_key"),
            username=os.getenv("HTTP_BASIC_USER"),
            password=os.getenv("HTTP_BASIC_PASSWORD"),
        )


@dataclass(frozen=True)
class PaginationConfig:
    """Pagination rules for cursor, offset/limit, or page-number APIs."""

    style: PaginationStyle = "cursor"
    page_size: int = 100
    cursor_param: str = "cursor"
    cursor_response_path: str = "next_cursor"
    offset_param: str = "offset"
    limit_param: str = "limit"
    page_param: str = "page"
    page_size_param: str = "per_page"
    records_path: str = "items"
    max_pages: int | None = None


@dataclass(frozen=True)
class HttpSourceConfig:
    """Transport, auth, retry, and rate-limit settings for HttpSource."""

    base_url: str
    endpoint: str = ""
    timeout_seconds: float = 30.0
    max_retries: int = 3
    retry_backoff_seconds: float = 0.5
    requests_per_second: float | None = None
    default_params: dict[str, Any] = field(default_factory=dict)
    default_headers: dict[str, str] = field(default_factory=dict)
    auth: HttpAuthConfig = field(default_factory=HttpAuthConfig)
    pagination: PaginationConfig = field(default_factory=PaginationConfig)


def _extract_path(payload: Any, path: str) -> Any:
    if not path:
        return payload
    current = payload
    for part in path.split("."):
        if isinstance(current, Mapping) and part in current:
            current = current[part]
        else:
            return None
    return current


def _sanitize_for_log(record: Mapping[str, Any]) -> dict[str, Any]:
    return redact_mapping(dict(record))


def create_http_client() -> HttpClientProtocol:
    """Lazily create an httpx client under the optional 'http' extra."""
    try:
        import httpx  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "httpx is required for HttpSource; install with `pip install 'mini-marmaray[http]'`"
        ) from exc
    return cast(HttpClientProtocol, httpx.Client())


class HttpSource(ISource):
    """Reads records from paginated HTTP/REST endpoints with resumable cursors."""

    def __init__(
        self,
        config: HttpSourceConfig,
        *,
        client: HttpClientProtocol | None = None,
        initial_cursor: dict[str, Any] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if not config.base_url.strip():
            raise ValueError("base_url must be non-empty")
        if config.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if config.max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        if config.requests_per_second is not None and config.requests_per_second <= 0:
            raise ValueError("requests_per_second must be positive")
        if config.pagination.page_size <= 0:
            raise ValueError("pagination.page_size must be positive")

        self._config = config
        self._client = client
        self._sleep = sleep_fn
        self._last_request_at: float | None = None
        self._cursor_state: dict[str, Any] = self._default_cursor_state()
        if initial_cursor:
            self.restore_cursor_state(initial_cursor)

    def _default_cursor_state(self) -> dict[str, Any]:
        style = self._config.pagination.style
        if style == "offset":
            return {"style": "offset", "offset": 0}
        if style == "page":
            return {"style": "page", "page": 1}
        return {"style": "cursor", "cursor": None}

    def cursor_state(self) -> dict[str, Any]:
        """Return a serializable snapshot of the current pagination cursor."""
        return dict(self._cursor_state)

    def save_cursor(self, path: str | Path) -> None:
        """Persist the current cursor state to disk."""
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(self.cursor_state(), indent=2), encoding="utf-8")

    def restore_cursor(self, path: str | Path) -> None:
        """Load a previously saved cursor state from disk."""
        target = Path(path)
        data = json.loads(target.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Saved cursor file must contain a JSON object")
        self.restore_cursor_state(data)

    def restore_cursor_state(self, state: Mapping[str, Any]) -> None:
        """Restore cursor state from an in-memory mapping."""
        merged = self._default_cursor_state()
        merged.update(state)
        self._cursor_state = merged

    def _get_client(self) -> HttpClientProtocol:
        if self._client is None:
            self._client = create_http_client()
        return self._client

    def _build_url(self) -> str:
        base = self._config.base_url.rstrip("/")
        ep = self._config.endpoint.lstrip("/")
        return f"{base}/{ep}" if ep else base

    def _build_headers(self) -> dict[str, str]:
        headers = dict(self._config.default_headers)
        auth = self._config.auth
        if auth.auth_type == "bearer" and auth.token:
            headers.setdefault("Authorization", f"Bearer {auth.token}")
        elif auth.auth_type == "api_key_header" and auth.token:
            headers.setdefault(auth.header_name, auth.token)
        elif auth.auth_type == "basic" and auth.username is not None:
            import base64

            raw = f"{auth.username}:{auth.password or ''}".encode()
            encoded = base64.b64encode(raw).decode("ascii")
            headers.setdefault("Authorization", f"Basic {encoded}")
        return headers

    def _build_page_params(self) -> dict[str, Any]:
        params = dict(self._config.default_params)
        auth = self._config.auth
        if auth.auth_type == "api_key_query" and auth.token:
            params.setdefault(auth.query_param, auth.token)

        pag = self._config.pagination
        if pag.style == "cursor":
            params[pag.cursor_param + "_limit"] = pag.page_size
            cursor = self._cursor_state.get("cursor")
            if cursor is not None:
                params[pag.cursor_param] = cursor
        elif pag.style == "offset":
            params[pag.offset_param] = int(self._cursor_state.get("offset", 0))
            params[pag.limit_param] = pag.page_size
        elif pag.style == "page":
            params[pag.page_param] = int(self._cursor_state.get("page", 1))
            params[pag.page_size_param] = pag.page_size
        return params

    def _throttle(self) -> None:
        rps = self._config.requests_per_second
        if rps is None:
            return
        min_interval = 1.0 / rps
        now = time.monotonic()
        if self._last_request_at is not None:
            elapsed = now - self._last_request_at
            if elapsed < min_interval:
                self._sleep(min_interval - elapsed)
        self._last_request_at = time.monotonic()

    def _request_with_retry(
        self,
        url: str,
        params: Mapping[str, Any],
        headers: Mapping[str, str],
    ) -> Any:
        client = self._get_client()
        last_error: Exception | None = None

        for attempt in range(self._config.max_retries + 1):
            self._throttle()
            try:
                response = client.get(
                    url,
                    params=params,
                    headers=headers,
                    timeout=self._config.timeout_seconds,
                )
            except Exception as exc:
                last_error = exc
                if attempt >= self._config.max_retries:
                    break
                delay = self._config.retry_backoff_seconds * (2**attempt)
                logger.warning(
                    "HTTP request failed (attempt %d/%d); retrying in %.2fs",
                    attempt + 1,
                    self._config.max_retries + 1,
                    delay,
                )
                self._sleep(delay)
                continue

            status = response.status_code
            if status in TRANSIENT_STATUS_CODES:
                last_error = HttpRetryError(f"Transient HTTP status {status}")
                if attempt >= self._config.max_retries:
                    break
                retry_after = response.headers.get("Retry-After")
                try:
                    delay = (
                        float(retry_after)
                        if retry_after is not None
                        else self._config.retry_backoff_seconds * (2**attempt)
                    )
                except ValueError:
                    delay = self._config.retry_backoff_seconds * (2**attempt)
                logger.warning(
                    "Transient HTTP %d (attempt %d/%d); retrying in %.2fs",
                    status,
                    attempt + 1,
                    self._config.max_retries + 1,
                    delay,
                )
                self._sleep(delay)
                continue

            if status >= 400:
                raise RuntimeError(f"HTTP request failed with status {status}")

            return response.json()

        raise HttpRetryError("Exhausted retries for HTTP request") from last_error

    def iter_chunks(self, chunk_size: int | None = None) -> Iterator[list[dict[str, Any]]]:
        """Yield page/chunk lists of records while updating resumable cursor state."""
        url = self._build_url()
        headers = self._build_headers()
        pag = self._config.pagination
        pages_fetched = 0

        while True:
            if pag.max_pages is not None and pages_fetched >= pag.max_pages:
                break

            params = self._build_page_params()
            payload = self._request_with_retry(url, params, headers)
            pages_fetched += 1

            raw_records = _extract_path(payload, pag.records_path)
            if not isinstance(raw_records, list):
                raise ValueError(f"Expected list at pagination records_path {pag.records_path!r}")
            records = [r for r in raw_records if isinstance(r, dict)]

            if logger.isEnabledFor(logging.DEBUG) and records:
                logger.debug(
                    "Fetched page %d (%d records); sample=%s",
                    pages_fetched,
                    len(records),
                    _sanitize_for_log(records[0]),
                )

            if chunk_size is not None and chunk_size > 0:
                for i in range(0, len(records), chunk_size):
                    yield records[i : i + chunk_size]
            elif records:
                yield records

            if not records:
                break

            if pag.style == "cursor":
                next_cursor = _extract_path(payload, pag.cursor_response_path)
                self._cursor_state["cursor"] = next_cursor
                if not next_cursor:
                    break
            elif pag.style == "offset":
                if len(records) < pag.page_size:
                    break
                self._cursor_state["offset"] = int(self._cursor_state.get("offset", 0)) + len(
                    records
                )
            elif pag.style == "page":
                if len(records) < pag.page_size:
                    break
                self._cursor_state["page"] = int(self._cursor_state.get("page", 1)) + 1

    def iter_records(self) -> Iterator[dict[str, Any]]:
        """Yield records lazily across all remaining pages."""
        for chunk in self.iter_chunks():
            yield from chunk

    def iter_data(self) -> Iterator[AvroPayload]:
        """Yield ``AvroPayload`` items with pagination metadata."""
        for record in self.iter_records():
            yield AvroPayload(
                data=record,
                metadata={
                    "source": "http",
                    "base_url": self._config.base_url,
                    "endpoint": self._config.endpoint,
                    "cursor": self.cursor_state(),
                },
            )

    def read(self) -> list[dict[str, Any]]:
        """Read all remaining records into a list."""
        return list(self.iter_records())

    def get_data(self) -> list[AvroPayload]:
        """Read all remaining records as ``AvroPayload`` instances."""
        return list(self.iter_data())

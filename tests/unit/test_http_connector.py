"""Unit tests for optional paginated HTTP/REST source connector."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from mini_marmaray.common.connectors.http_connector import (
    HttpAuthConfig,
    HttpRetryError,
    HttpSource,
    HttpSourceConfig,
    PaginationConfig,
)


class FakeResponse:
    def __init__(self, status_code: int, body: Any, headers: dict[str, str] | None = None):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}

    def json(self) -> Any:
        return self._body


class ScriptedHttpClient:
    def __init__(self, responses: list[FakeResponse]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def get(self, url: str, *, params=None, headers=None, timeout: float = 30.0):
        self.calls.append(
            {
                "url": url,
                "params": dict(params or {}),
                "headers": dict(headers or {}),
                "timeout": timeout,
            }
        )
        return self._responses.pop(0)


def test_http_source_cursor_pagination_and_save_restore(tmp_path: Path) -> None:
    client = ScriptedHttpClient(
        [
            FakeResponse(200, {"items": [{"id": 1}, {"id": 2}], "next_cursor": "cur-2"}),
            FakeResponse(200, {"items": [{"id": 3}], "next_cursor": None}),
        ]
    )
    cfg = HttpSourceConfig(
        base_url="https://api.example.com",
        endpoint="/v1/events",
        auth=HttpAuthConfig(auth_type="bearer", token="secret-token"),
        pagination=PaginationConfig(style="cursor", page_size=2),
    )
    source = HttpSource(cfg, client=client, sleep_fn=lambda _: None)

    rows = source.read()
    assert rows == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert client.calls[0]["headers"]["Authorization"] == "Bearer secret-token"

    cursor_file = tmp_path / "cursor.json"
    source.save_cursor(cursor_file)

    resumed = HttpSource(cfg, client=ScriptedHttpClient([]), sleep_fn=lambda _: None)
    resumed.restore_cursor(cursor_file)
    assert resumed.cursor_state()["cursor"] is None


def test_http_source_retries_transient_503_and_429() -> None:
    client = ScriptedHttpClient(
        [
            FakeResponse(503, {}, headers={"Retry-After": "0"}),
            FakeResponse(429, {}),
            FakeResponse(200, {"items": [{"id": 10}], "next_cursor": None}),
        ]
    )
    cfg = HttpSourceConfig(
        base_url="https://api.example.com",
        endpoint="/events",
        max_retries=3,
        retry_backoff_seconds=0.0,
    )
    source = HttpSource(cfg, client=client, sleep_fn=lambda _: None)
    assert source.read() == [{"id": 10}]
    assert len(client.calls) == 3


def test_http_source_exhausts_retries_raises() -> None:
    client = ScriptedHttpClient([FakeResponse(502, {}), FakeResponse(502, {})])
    cfg = HttpSourceConfig(
        base_url="https://api.example.com",
        endpoint="/events",
        max_retries=1,
        retry_backoff_seconds=0.0,
    )
    source = HttpSource(cfg, client=client, sleep_fn=lambda _: None)
    with pytest.raises(HttpRetryError):
        source.read()


def test_http_source_offset_and_page_pagination() -> None:
    offset_client = ScriptedHttpClient(
        [
            FakeResponse(200, {"items": [{"id": 1}, {"id": 2}]}),
            FakeResponse(200, {"items": [{"id": 3}]}),
        ]
    )
    offset_cfg = HttpSourceConfig(
        base_url="https://api.example.com",
        pagination=PaginationConfig(style="offset", page_size=2),
    )
    assert HttpSource(offset_cfg, client=offset_client).read() == [
        {"id": 1},
        {"id": 2},
        {"id": 3},
    ]

    page_client = ScriptedHttpClient(
        [
            FakeResponse(200, {"items": [{"id": 1}, {"id": 2}]}),
            FakeResponse(200, {"items": [{"id": 3}]}),
        ]
    )
    page_cfg = HttpSourceConfig(
        base_url="https://api.example.com",
        pagination=PaginationConfig(style="page", page_size=2),
    )
    assert HttpSource(page_cfg, client=page_client).read() == [
        {"id": 1},
        {"id": 2},
        {"id": 3},
    ]

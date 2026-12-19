"""HTTP/1.1 header flush boundaries for opt-in response coalescing."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest

from anycorn.config import Config

from .helpers import serve_in_memory

if TYPE_CHECKING:
    from anycorn.typing import ASGIReceiveCallable, ASGISendCallable, Scope

GET = b"GET / HTTP/1.1\r\nHost: anycorn\r\n\r\n"


@pytest.mark.anyio
@pytest.mark.parametrize(("limit", "first"), [(0, None), (1, None), (2, b""), (2, b"a")])
async def test_response_flush_boundary(limit: int, first: bytes | None) -> None:
    """Eligible headers flush with the first chunk, even if empty. Others arrive immediately."""
    config = Config()
    config.h11_coalesce_max_bytes = limit
    release = anyio.Event()
    remaining = b"ab"[len(first or b"") :]

    async def app(_scope: Scope, receive: ASGIReceiveCallable, send: ASGISendCallable) -> None:
        await receive()
        await send(
            {"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"2")]}
        )
        if first is not None:
            await send({"type": "http.response.body", "body": first, "more_body": True})
        await release.wait()
        await send({"type": "http.response.body", "body": remaining, "more_body": False})

    with anyio.fail_after(5):
        async with serve_in_memory(app, config) as stream:
            await stream.send_all(GET)
            response = await stream.receive_some()
            assert response.startswith(b"HTTP/1.1 200 ")
            assert response.endswith(b"\r\n\r\n" + (first or b""))
            release.set()
            assert await stream.receive_some() == remaining

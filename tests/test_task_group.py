"""Delivery and cancellation at the ASGI application queue."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest

from anycorn.app_wrappers import ASGIWrapper
from anycorn.config import Config
from anycorn.task_group import TaskGroup

if TYPE_CHECKING:
    from anycorn.typing import (
        ASGIReceiveCallable,
        ASGIReceiveEvent,
        ASGISendCallable,
        ASGISendEvent,
        HTTPScope,
        Scope,
    )


@pytest.mark.anyio
async def test_app_queue_backpressure_and_cancellation(http_scope: HTTPScope) -> None:
    """Cancelled sends leave no queued event and a full queue preserves delivery order."""
    config = Config()
    config.max_app_queue_size = 1
    release = anyio.Event()
    sent = anyio.Event()
    received: list[ASGIReceiveEvent] = []

    async def app(_scope: Scope, receive: ASGIReceiveCallable, _send: ASGISendCallable) -> None:
        await release.wait()
        received.append(await receive())
        received.append(await receive())

    async def send(_message: ASGISendEvent | None) -> None:
        pass

    async def disconnect() -> None:
        await put({"type": "http.disconnect"})
        sent.set()

    with anyio.fail_after(5):
        async with TaskGroup() as group:
            put = await group.spawn_app(ASGIWrapper(app), config, http_scope, send)
            with anyio.CancelScope() as cancelled:
                cancelled.cancel()
                await put({"type": "http.disconnect"})
            assert cancelled.cancelled_caught

            request: ASGIReceiveEvent = {"type": "http.request", "body": b"ok", "more_body": False}
            await put(request)
            group.spawn(disconnect)
            await anyio.wait_all_tasks_blocked()
            assert not sent.is_set()
            release.set()

    assert sent.is_set()
    assert received == [request, {"type": "http.disconnect"}]


@pytest.mark.anyio
@pytest.mark.parametrize("capacity", [0, 1])
async def test_app_exit_releases_blocked_producer(http_scope: HTTPScope, capacity: int) -> None:
    """A zero or full queue blocks until the app exits, even if it never reads."""
    config = Config()
    config.max_app_queue_size = capacity
    release = anyio.Event()
    sent = anyio.Event()

    async def app(_scope: Scope, _receive: ASGIReceiveCallable, _send: ASGISendCallable) -> None:
        await release.wait()

    async def send(_message: ASGISendEvent | None) -> None:
        pass

    async def produce() -> None:
        for _ in range(capacity + 1):
            await put({"type": "http.request", "body": b"data", "more_body": True})
        sent.set()

    with anyio.fail_after(5):
        async with TaskGroup() as group:
            put = await group.spawn_app(ASGIWrapper(app), config, http_scope, send)
            group.spawn(produce)
            await anyio.wait_all_tasks_blocked()
            assert not sent.is_set()
            release.set()
            await sent.wait()
            await put({"type": "http.disconnect"})

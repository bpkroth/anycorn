"""Tests for TCPServer connection teardown."""

from __future__ import annotations

import errno
import socket
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

import anyio
import h11
import pytest
import wsproto
import wsproto.events

from anycorn.app_wrappers import ASGIWrapper
from anycorn.config import Config
from anycorn.events import RawData
from anycorn.protocol import ProtocolWrapper
from anycorn.tcp_server import TCPServer
from anycorn.worker_context import WorkerContext

from .helpers import (
    SANITY_BODY,
    MemorySocketStream,
    memory_socket_stream_pair,
    sanity_framework,
    serve_in_memory,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path

    from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream

    from anycorn.typing import ASGIReceiveCallable, ASGISendCallable, Scope


class _UnreachableOnCloseStream(MemorySocketStream):
    """A stream whose close raises a network-unreachable OSError.

    asyncio maps only a handful of errno (ECONNRESET, EPIPE, ...) to ConnectionError;
    EHOSTUNREACH and its kin (ENETUNREACH, ETIMEDOUT) stay plain OSError, as an abrupt
    client disconnect - a deleted pod, a pulled cable - can produce.
    """

    def __init__(
        self,
        receive_stream: MemoryObjectReceiveStream[bytes],
        send_stream: MemoryObjectSendStream[bytes],
        attributes: Mapping[Any, Callable[[], Any]],
    ) -> None:
        super().__init__(receive_stream, send_stream, attributes)
        self.aclose_called = False

    async def aclose(self) -> None:
        self.aclose_called = True
        await super().aclose()
        raise OSError(errno.EHOSTUNREACH, "No route to host")


@pytest.mark.anyio
async def test_a_connection_whose_close_fails_does_not_crash_the_server() -> None:
    """The teardown OSError must not escape run(), which is where it would land.

    _close() runs from run()'s finally - outside its own `except OSError` - and from
    protocol_send, so an escaping OSError crashes the connection task or propagates
    back into the ASGI app (https://github.com/pgjones/hypercorn/issues/361). Driving
    a whole request through means run() really is what has to survive it, rather than
    _close() being called directly and the caller assumed.
    """
    client_stream, plain_server_stream = memory_socket_stream_pair()
    server_stream = _UnreachableOnCloseStream(
        plain_server_stream._receive_stream,
        plain_server_stream._send_stream,
        plain_server_stream.extra_attributes,
    )
    server = TCPServer(
        ASGIWrapper(sanity_framework), Config(), WorkerContext(None), {}, server_stream
    )

    client = h11.Connection(h11.CLIENT)
    statuses = []
    # Only the client end is closed here: closing the server end is the server's job,
    # and this one raises by design, so doing it again would be the test failing itself
    async with client_stream:
        # An escaping OSError propagates out of the task group, which is the assertion
        with anyio.fail_after(5):
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(server.run)

                await client_stream.send_all(
                    client.send(
                        h11.Request(
                            method="POST",
                            target="/",
                            headers=[
                                (b"host", b"anycorn"),
                                (b"connection", b"close"),
                                (b"content-length", b"%d" % len(SANITY_BODY)),
                            ],
                        )
                    )
                )
                await client_stream.send_all(client.send(h11.Data(data=SANITY_BODY)))
                await client_stream.send_all(client.send(h11.EndOfMessage()))

                while True:
                    event = client.next_event()
                    if event is h11.NEED_DATA:
                        client.receive_data(await client_stream.receive_some(4096))
                    elif isinstance(event, h11.Response):
                        statuses.append(event.status_code)
                    elif isinstance(event, h11.ConnectionClosed):
                        break

                # _read_data stays parked on the memory stream once it is closed, as
                # serve_in_memory also has to allow for, so stop the server rather
                # than wait on a run() that will not return
                task_group.cancel_scope.cancel()

    # The request was served, and the failing teardown did not take run() down with it
    assert statuses == [200]
    assert server_stream.aclose_called


@pytest.mark.anyio
@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="Requires Unix sockets")
@pytest.mark.parametrize("protocol", ["http", "websocket"])
async def test_unix_socket_scope(
    protocol: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Keep the socket name short even when the temporary directory has a long path.
    monkeypatch.chdir(tmp_path)
    path = "anycorn.sock"
    addresses = []

    async def app(scope: Scope, _receive: ASGIReceiveCallable, send: ASGISendCallable) -> None:
        assert scope["type"] != "lifespan"
        addresses.append((scope["type"], scope["server"], scope["client"]))
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 1000, "reason": ""})
        else:
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"", "more_body": False})

    async with (
        await anyio.create_unix_listener(path) as listener,
        await anyio.connect_unix(path) as client,
    ):
        stream = await listener.accept()
        server = TCPServer(ASGIWrapper(app), Config(), WorkerContext(None), {}, stream)
        request = b"GET / HTTP/1.1\r\nHost: anycorn\r\nConnection: close\r\n\r\n"
        if protocol == "websocket":
            ws = wsproto.WSConnection(wsproto.ConnectionType.CLIENT)
            request = ws.send(wsproto.events.Request(host="anycorn", target="/"))

        with anyio.fail_after(5):
            await client.send(request)
            await server.run()

    assert addresses == [(protocol, (path, None), None)]


@pytest.mark.anyio
async def test_empty_write() -> None:
    """An empty event bypasses the send lock and leaves the next write intact."""
    client, stream = memory_socket_stream_pair()
    server = TCPServer(ASGIWrapper(sanity_framework), Config(), WorkerContext(None), {}, stream)
    async with client, stream:
        async with server.send_lock:
            await server.protocol_send(RawData(data=b""))
        await server.protocol_send(RawData(data=b"data"))
        assert await client.receive_some() == b"data"


@pytest.mark.anyio
async def test_cancelled_empty_write() -> None:
    """Skipping an empty write must still deliver pending cancellation."""
    client, stream = memory_socket_stream_pair()
    server = TCPServer(ASGIWrapper(sanity_framework), Config(), WorkerContext(None), {}, stream)
    async with client, stream:
        with anyio.CancelScope() as scope:
            scope.cancel()
            await server.protocol_send(RawData(data=b""))
        assert scope.cancelled_caught


@pytest.mark.anyio
async def test_read_timeout_during_partial_request() -> None:
    """A configured read timeout still closes a stalled request before keep-alive expires."""
    config = Config()
    config.read_timeout = 1
    config.keep_alive_timeout = 60
    async with serve_in_memory(sanity_framework, config) as client:
        await client.send_all(b"GET /")
        with anyio.fail_after(5):
            assert await client.receive_some(1024) == b""


@pytest.mark.anyio
@pytest.mark.parametrize("read_timeout", [None, 5])
async def test_batched_upload(monkeypatch: pytest.MonkeyPatch, read_timeout: int | None) -> None:
    """The reader ramps up to bounded body events without reading ahead through a full queue."""
    config = Config()
    config.tcp_batch_reads = True
    config.max_app_queue_size = 1
    config.read_timeout = read_timeout
    chunk = 64 * 1024
    body = b"".join(bytes([i]) * chunk for i in range(5)) + b"tail"
    headers = b"PUT / HTTP/1.1\r\nHost: anycorn\r\nContent-Length: %d\r\n\r\n" % len(body)
    reads: list[int] = []
    parts: list[bytes] = []
    started = anyio.Event()
    release = anyio.Event()
    read = MemorySocketStream.receive

    async def receive_bytes(stream: MemorySocketStream, max_bytes: int = chunk) -> bytes:
        data = await read(stream, max_bytes)
        reads.append(len(data))
        return data

    async def app(_scope: Scope, receive: ASGIReceiveCallable, send: ASGISendCallable) -> None:
        started.set()
        await release.wait()
        while True:
            event = await receive()
            assert event["type"] == "http.request"
            parts.append(event["body"])
            if not event["more_body"]:
                break
        await send({"type": "http.response.start", "status": 204, "headers": []})
        await send({"type": "http.response.body", "body": b"", "more_body": False})

    monkeypatch.setattr(MemorySocketStream, "receive", receive_bytes)
    with anyio.fail_after(5):
        async with serve_in_memory(app, config) as client:
            await client.send_all(headers + body)
            await started.wait()
            await anyio.wait_all_tasks_blocked()
            assert reads == [chunk, 4 * chunk]
            release.set()
            assert (await client.receive_some()).startswith(b"HTTP/1.1 204 ")
    assert max(map(len, parts)) <= chunk
    assert b"".join(parts) == body


@pytest.mark.anyio
@pytest.mark.parametrize("cancel_at", [1, 2])
async def test_cancel_between_buffered_pieces(cancel_at: int) -> None:
    """Cancellation stops delivery both before and inside a larger read."""
    config = Config()
    config.tcp_batch_reads = True
    client, stream = memory_socket_stream_pair()
    server = TCPServer(ASGIWrapper(sanity_framework), config, WorkerContext(None), {}, stream)
    delivered: list[bytes] = []

    async def handle(event: RawData) -> None:
        delivered.append(event.data)
        if len(delivered) == cancel_at:
            scope.cancel()

    server.protocol = Mock(spec=ProtocolWrapper, handle=handle)
    async with client, stream:
        prefix = b"a" * (64 * 1024)
        await client.send_all(prefix * 2 + b"suffix")
        with anyio.CancelScope() as scope:
            await server._read_data()
        assert scope.cancelled_caught
    assert delivered == [prefix] * cancel_at


@pytest.mark.anyio
@pytest.mark.parametrize("slow", [False, True])
async def test_batch_backoff(monkeypatch: pytest.MonkeyPatch, *, slow: bool) -> None:
    """Costly dispatch shrinks the next read, and a short read ends either burst."""
    config = Config()
    config.tcp_batch_reads = True
    client, stream = memory_socket_stream_pair()
    server = TCPServer(ASGIWrapper(sanity_framework), config, WorkerContext(None), {}, stream)
    chunk = 64 * 1024
    sizes: list[int] = []
    clock = 0
    read = MemorySocketStream.receive

    async def receive_bytes(stream: MemorySocketStream, max_bytes: int) -> bytes:
        sizes.append(max_bytes)
        return await read(stream, max_bytes)

    async def handle(_event: RawData) -> None:
        nonlocal clock
        if slow:
            clock += 1_000_000

    monkeypatch.setattr("anycorn.tcp_server.monotonic_ns", lambda: clock)
    monkeypatch.setattr(MemorySocketStream, "receive", receive_bytes)
    server.protocol = Mock(spec=ProtocolWrapper, handle=handle)
    async with client, stream:
        await client.send_all(b"x" * (5 * chunk) + b"tail")
        await client.send_eof()
        await server._read_data()
    assert sizes == [chunk, 4 * chunk, chunk if slow else 4 * chunk, chunk]


@pytest.mark.anyio
async def test_early_response_with_full_queue() -> None:
    """An unread end marker cannot block the response that frees its queue."""
    config = Config()
    config.max_app_queue_size = 1
    finished = anyio.Event()

    async def app(_scope: Scope, receive: ASGIReceiveCallable, send: ASGISendCallable) -> None:
        await send({"type": "http.response.start", "status": 204, "headers": []})
        await send({"type": "http.response.body", "body": b"", "more_body": False})
        assert await receive() == {"type": "http.request", "body": b"", "more_body": False}
        assert await receive() == {"type": "http.disconnect"}
        finished.set()

    async with serve_in_memory(app, config) as client:
        with anyio.fail_after(3):
            for _ in range(2):
                finished = anyio.Event()
                await client.send_all(b"GET / HTTP/1.1\r\nHost: anycorn\r\n\r\n")
                assert (await client.receive_some()).startswith(b"HTTP/1.1 204 ")
                await finished.wait()

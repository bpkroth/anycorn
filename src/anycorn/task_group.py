"""Task group implementation wrapping anyio for concurrent ASGI request handling."""

from __future__ import annotations

import sys
from contextlib import closing, suppress
from typing import TYPE_CHECKING, Any

import anyio
import anyio.abc
import anyio.from_thread
import anyio.lowlevel
import anyio.streams.memory
import anyio.to_thread

from .typing import AppWrapper, ASGIReceiveEvent, ASGISendEvent, Scope

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from types import TracebackType

    from .config import Config

if sys.version_info >= (3, 11):
    from typing import Self
else:
    from exceptiongroup import BaseExceptionGroup
    from typing_extensions import Self


# A one-chunk request is queued as a body followed by an end marker.
_INLINE_EVENTS = 2

_Channels = tuple[
    anyio.streams.memory.MemoryObjectSendStream[ASGIReceiveEvent],
    anyio.streams.memory.MemoryObjectReceiveStream[ASGIReceiveEvent],
]


class _AppQueue:
    """Keep a short request inline until a producer or consumer needs a stream.

    Once either side might wait, AnyIO owns all subsequent delivery.
    The inline queue also bounds the cost of switching to a stream.
    """

    def __init__(self, capacity: int) -> None:
        self._capacity = capacity
        self._closed = False
        self._pending: list[ASGIReceiveEvent] = []
        self._streams: _Channels | None = None
        # Zero capacity requires a rendezvous even for the first event.
        if not isinstance(capacity, int) or capacity <= 0:
            self._channels()

    def _channels(self) -> _Channels:
        """Switch once, transferring pending events inside the configured bound."""
        if self._streams is None:
            self._streams = anyio.create_memory_object_stream[ASGIReceiveEvent](self._capacity)
            for message in self._pending:
                self._streams[0].send_nowait(message)
            self._pending.clear()
        return self._streams

    async def put(self, message: ASGIReceiveEvent) -> None:
        """Deliver without waiting when possible, honoring cancellation and backpressure."""
        await anyio.lowlevel.checkpoint_if_cancelled()
        if self._closed:
            return
        if (
            self._streams is None
            and len(self._pending) < self._capacity
            and len(self._pending) < _INLINE_EVENTS
        ):
            self._pending.append(message)
            return
        sender, _ = self._channels()
        with suppress(anyio.BrokenResourceError, anyio.ClosedResourceError):
            try:
                sender.send_nowait(message)
            except anyio.WouldBlock:
                if message["type"] == "http.disconnect":
                    # The app can be finishing its response in this very task.
                    # It cannot drain the queue until that send returns.
                    sender.close()
                else:
                    await sender.send(message)

    async def receive(self) -> ASGIReceiveEvent:
        """Starlette polls for a buffered disconnect from an already cancelled scope."""
        if self._closed:
            raise anyio.ClosedResourceError
        if self._pending:
            return self._pending.pop(0)
        _, receiver = self._channels()
        try:
            return receiver.receive_nowait()
        except anyio.EndOfStream:
            return {"type": "http.disconnect"}
        except anyio.WouldBlock:
            return await receiver.receive()

    def close(self) -> None:
        """Release any blocked sender when the app exits."""
        self._closed = True
        self._pending.clear()
        if self._streams is not None:
            sender, receiver = self._streams
            receiver.close()
            sender.close()


async def _handle(  # noqa: PLR0913
    app: AppWrapper,
    config: Config,
    scope: Scope,
    queue: _AppQueue,
    send: Callable[[ASGISendEvent | None], Awaitable[None]],
    sync_spawn: Callable,
    call_soon: Callable,
) -> None:
    try:
        with closing(queue):
            await app(scope, queue.receive, send, sync_spawn, call_soon)
    except anyio.get_cancelled_exc_class():
        raise
    except BaseExceptionGroup as error:
        _, other_errors = error.split(anyio.get_cancelled_exc_class())
        if other_errors is not None:
            await config.log.exception("Error in ASGI Framework")
            await send(None)
        else:
            raise
    except Exception:  # noqa: BLE001
        await config.log.exception("Error in ASGI Framework")
    finally:
        await send(None)


class TaskGroup:
    """Manages concurrent ASGI app tasks using an anyio task group."""

    def __init__(self) -> None:
        self._task_group: anyio.abc.TaskGroup | None = None

    async def spawn_app(
        self,
        app: AppWrapper,
        config: Config,
        scope: Scope,
        send: Callable[[ASGISendEvent | None], Awaitable[None]],
    ) -> Callable[[ASGIReceiveEvent], Awaitable[None]]:
        """Spawn an ASGI app task and return a callable to send receive events to it."""
        queue = _AppQueue(config.max_app_queue_size)
        assert self._task_group is not None
        self._task_group.start_soon(
            _handle,
            app,
            config,
            scope,
            queue,
            send,
            anyio.to_thread.run_sync,
            anyio.from_thread.run,
        )

        return queue.put

    def spawn(self, func: Callable, *args: Any) -> None:  # noqa: ANN401
        """Spawn an arbitrary coroutine function in the task group."""
        assert self._task_group is not None
        self._task_group.start_soon(func, *args)

    async def __aenter__(self) -> Self:
        tg = anyio.create_task_group()
        self._task_group = await tg.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        assert self._task_group is not None
        await self._task_group.__aexit__(exc_type, exc_value, tb)
        self._task_group = None

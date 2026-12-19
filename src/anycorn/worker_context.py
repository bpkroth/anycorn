"""Worker context and event/task wrappers for anyio-based workers."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

import anyio
import anyio.lowlevel

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from .typing import Event, SingleTask, TaskGroup


async def _run_task(scope: anyio.CancelScope, action: Callable[[], Awaitable[None]]) -> None:
    with scope:
        # The task may already have been stopped or replaced before its first turn.
        await anyio.lowlevel.checkpoint_if_cancelled()
        await action()


class AnyioSingleTask:
    """Manages a single restartable background task using an anyio CancelScope."""

    def __init__(self) -> None:
        self._handle: anyio.CancelScope | None = None
        self._lock = anyio.Lock()

    async def restart(self, task_group: TaskGroup, action: Callable) -> None:
        """Schedule the replacement before cancelling the previous task.

        A QUIC timer can restart itself, so its successor must be armed before
        self-cancellation. Creating the scope here avoids waiting for the child
        to start while holding the lock.
        """
        async with self._lock:
            previous = self._handle
            scope = anyio.CancelScope()
            task_group.spawn(_run_task, scope, action)
            self._handle = scope
            if previous is not None:
                previous.cancel()

    async def stop(self) -> None:
        """Cancel and clear the current task, if any."""
        async with self._lock:
            if self._handle is not None:
                self._handle.cancel()
            self._handle = None


class EventWrapper:
    """Async event primitive wrapping anyio.Event with a clear() operation."""

    def __init__(self) -> None:
        self._event = anyio.Event()

    async def clear(self) -> None:
        """Reset the event to the unset state."""
        self._event = anyio.Event()

    async def wait(self) -> None:
        """Wait until the event is set."""
        await self._event.wait()

    async def set(self) -> None:
        """Set the event, waking any waiters."""
        self._event.set()

    def is_set(self) -> bool:
        """Return True if the event has been set."""
        return self._event.is_set()


class WorkerContext:
    """Shared state for a single worker, tracking requests and shutdown signals."""

    event_class: ClassVar[type[Event]] = EventWrapper
    single_task_class: ClassVar[type[SingleTask]] = AnyioSingleTask

    def __init__(self, max_requests: int | None) -> None:
        self.max_requests = max_requests
        self.requests = 0
        self.terminate = self.event_class()
        self.terminated = self.event_class()

    async def mark_request(self) -> None:
        """Increment the request counter and signal termination if the limit is reached."""
        if self.max_requests is None:
            return

        self.requests += 1
        if self.requests > self.max_requests:
            await self.terminate.set()

    @staticmethod
    async def sleep(wait: float) -> None:
        """Sleep for *wait* seconds."""
        return await anyio.sleep(wait)

    @staticmethod
    def time() -> float:
        """Return the current event-loop time."""
        return anyio.current_time()

    @staticmethod
    def move_on_after(delay: float | None) -> anyio.CancelScope:
        """Return a scope that cancels itself once *delay* seconds have passed.

        Goes through the context alongside `sleep()` and `time()` so that the clock a
        connection ages by is the worker's rather than the wall's, which is what lets
        tests fire a timeout at a chosen moment instead of waiting one out.
        """
        return anyio.move_on_after(delay)

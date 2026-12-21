import asyncio
import concurrent.futures
import inspect
import threading
from concurrent.futures import Executor
from typing import Any, Coroutine, Optional, TypeVar

from ._logger import dbos_logger


def retrieve_future_exception(future: "asyncio.Future[Any]") -> None:
    """Mark a future's exception as retrieved so asyncio does not report it at GC."""
    if not future.cancelled():
        future.exception()


class BackgroundEventLoop:
    """
    This is the event loop to which DBOS submits any coroutines that are not started from within an event loop.
    In particular, coroutines submitted to queues (such as from scheduled workflows) run on this event loop.

    If a main event loop is known (because an event loop existed in the thread that called DBOS.launch)
    then coroutines are submitted there instead.
    """

    def __init__(self) -> None:
        self._main_loop: Optional[asyncio.AbstractEventLoop] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._running = False
        self._ready = threading.Event()
        self._executor: Optional[Executor] = None

    def start(self, executor: Optional[Executor] = None) -> None:
        """Start the loop. Its asyncio.to_thread calls, such as each workflow's outcome
        write, run on executor if given rather than on asyncio's default pool, which
        max_executor_threads does not bound."""
        if self._running:
            return

        self._executor = executor
        self.set_main_loop()
        self._thread = threading.Thread(target=self._run_event_loop, daemon=True)
        self._thread.start()
        self._ready.wait()  # Wait until the loop is running

    def stop(self, timeout: Optional[float] = 10.0) -> None:
        if not self._running or self._loop is None or self._thread is None:
            return

        asyncio.run_coroutine_threadsafe(self._shutdown(), self._loop)
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            dbos_logger.warning(
                "BackgroundEventLoop thread did not exit within timeout"
            )
        self._running = False

    def _run_event_loop(self) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        if self._executor is not None:
            self._loop.set_default_executor(self._executor)

        self._running = True
        self._ready.set()  # Signal that the loop is ready

        try:
            self._loop.run_forever()
        finally:
            self._loop.close()

    async def _shutdown(self) -> None:
        if self._loop is None:
            raise RuntimeError("Event loop not started")
        tasks = [
            task
            for task in asyncio.all_tasks(self._loop)
            if task is not asyncio.current_task(self._loop)
        ]

        for task in tasks:
            task.cancel()

        await asyncio.gather(*tasks, return_exceptions=True)
        # Suspended async generators are not tasks, but may still own resources.
        await self._loop.shutdown_asyncgens()
        # Lets a coroutine that finished in this iteration deliver its result.
        await asyncio.sleep(0)
        self._loop.stop()

    def set_main_loop(self) -> None:
        """
        Set the main loop to the currently running event loop.
        Should be called from the main thread.
        """
        try:
            self._main_loop = asyncio.get_running_loop()
        except:
            # There's no running event loop to set
            pass

    T = TypeVar("T")

    def target_loop(self) -> Optional[asyncio.AbstractEventLoop]:
        """The loop coroutines are submitted to: the adopted main loop if one is
        running, otherwise the background loop."""
        if self._main_loop is not None and self._main_loop.is_running():
            return self._main_loop
        return self._loop

    def submit_coroutine(self, coro: Coroutine[Any, Any, T]) -> T:
        """Submit a coroutine to the background event loop and block until it completes."""
        loop = self.target_loop()
        if loop is None:
            coro.close()
            raise RuntimeError("Event loop not started")
        try:
            running_loop: Optional[asyncio.AbstractEventLoop] = (
                asyncio.get_running_loop()
            )
        except RuntimeError:
            running_loop = None
        if running_loop is loop:
            # We are on the target loop's own thread. Blocking on .result() here
            # would deadlock: the loop can never run the coroutine while it is
            # blocked waiting for it. Fail loudly instead of hanging.
            coro.close()
            raise RuntimeError(
                "submit_coroutine was called from within its own event loop "
                "thread, which would deadlock. Schedule the coroutine without "
                "blocking instead."
            )
        try:
            future = asyncio.run_coroutine_threadsafe(coro, loop)
        except BaseException:
            # A closed loop refuses the coroutine before anything wraps it in a task.
            coro.close()
            raise
        while True:
            try:
                return future.result(timeout=1.0)
            except concurrent.futures.TimeoutError:
                # Read before done(), as a closed loop can no longer finish the coroutine.
                closed = loop.is_closed()
                # Finished just now, or the TimeoutError is the coroutine's own.
                if future.done():
                    return future.result()
                # A loop that closed with the coroutine still scheduled never resolves it.
                if closed:
                    if inspect.getcoroutinestate(coro) == inspect.CORO_CREATED:
                        coro.close()
                    raise RuntimeError("Event loop is closed") from None

import asyncio
import importlib.metadata
import math
import os
import sys
import threading
import uuid
from types import TracebackType
from typing import Any, List, Optional, Set, Tuple, Type, Union
from urllib.parse import unquote_plus

from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import DBAPIError

INTERNAL_QUEUE_NAME = "_dbos_internal_queue"


def duration_to_ms(seconds: float) -> int:
    """Round a duration up to whole milliseconds, ignoring float noise."""
    return math.ceil(round(seconds * 1000, 6))


def sqlite_has_subsec() -> bool:
    """Whether the linked SQLite library has the 'subsec' date modifier (SQLite 3.42+),
    which millisecond timestamps need. This depends on the SQLite library, not on the
    Python version: Python 3.12 on Debian 12 links SQLite 3.40, where
    unixepoch('subsec') returns NULL."""
    try:
        import sqlite3
    except ImportError:
        return False
    return sqlite3.sqlite_version_info >= (3, 42, 0)


def check_async(
    fn: str,
    *,
    alternative: Optional[str] = None,
    warn: bool = False,
) -> None:
    """Raise if fn, a blocking call, was called on a running event loop, which it would
    stall. The message points to fn's async variant, or to alternative when that is
    named differently. With warn, log a warning instead of raising."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    if warn:
        from dbos._logger import dbos_logger

        dbos_logger.warning(
            f"Synchronous '{fn}' was called from a running asyncio "
            f"event loop. This blocks the loop on a database round-trip. Use "
            f"'{alternative or fn + '_async'}' instead."
        )
        return
    message = f"{fn}() was called while an event loop is running."
    if alternative is not None:
        message += f" Use {alternative} instead."
    else:
        message += f" Use await {fn}_async(...) instead."
    raise RuntimeError(message)


class LoopAwareEvent(threading.Event):
    """A ``threading.Event`` that async callers can also await.

    DBOS signals these events from background threads: the Postgres LISTEN
    listener, the polling listener, or a fallback database re-check. A
    coroutine cannot wait on a plain ``threading.Event`` without either
    holding a thread-pool thread for the whole wait or sub-polling
    ``is_set()``. So each async waiter registers a future on its own event
    loop and ``set()`` wakes every registered waiter via
    ``call_soon_threadsafe``. Sync waiters use the inherited ``wait()``,
    unchanged.

    A single event may be awaited concurrently by any number of waiters,
    across any mix of event loops and threads.
    """

    def __init__(self) -> None:
        super().__init__()
        self._waiters: Set[Tuple[asyncio.AbstractEventLoop, "asyncio.Future[None]"]] = (
            set()
        )
        self._waiters_lock = threading.Lock()

    @staticmethod
    def _resolve(future: "asyncio.Future[None]") -> None:
        """Wake one async waiter. Runs on that waiter's event loop."""
        if not future.done():
            future.set_result(None)

    def set(self) -> None:
        # Set the flag before taking the lock so no wakeup is lost: a concurrent
        # wait_async either sees the flag under the lock and skips registering,
        # or is already in _waiters when the snapshot below drains it.
        super().set()
        with self._waiters_lock:
            waiters, self._waiters = self._waiters, set()
        for loop, waiter_future in waiters:
            try:
                loop.call_soon_threadsafe(self._resolve, waiter_future)
            except RuntimeError:
                pass  # The waiter's loop is closed; it has nothing left to wake.

    async def wait_async(self, timeout: float) -> bool:
        """Await the event, yielding to the loop. Returns whether it is set.

        May return False on a timeout, or spuriously if the event was cleared
        between the wakeup and this check, so callers must re-check their own
        condition rather than treat a return as delivery.
        """
        loop = asyncio.get_running_loop()
        with self._waiters_lock:
            if self.is_set():
                return True
            future: "asyncio.Future[None]" = loop.create_future()
            waiter = (loop, future)
            self._waiters.add(waiter)
        # Time out by resolving the waiter's own future rather than via asyncio.wait_for, which before Python 3.12 returns normally instead of re-raising when a cancellation lands after the future resolved, silently dropping it.
        timer = loop.call_later(max(timeout, 0), self._resolve, future)
        try:
            await future
        finally:
            timer.cancel()
            with self._waiters_lock:
                self._waiters.discard(waiter)
        return self.is_set()


class PollingLimiter:
    """A counting-semaphore-based limiter that caps how many DB-backed polling
    reads (from wait operations such as ``get_result``, ``recv``, ``get_event``,
    and ``read_stream``) may run concurrently against the system database pool.
    This keeps high-fan-out polling from checking out every pool connection and
    starving control-plane operations such as enqueue/dequeue, status writes,
    recovery, and cancellation.

    Use it as a context manager around the polling read::

        with self.poll_limiter:
            ...  # checkout a connection and run the poll query

    A non-positive limit disables the limiter: ``__enter__``/``__exit__`` become
    no-ops, so it adds no overhead when it is turned off. The same instance is
    shared across threads; the underlying ``threading.BoundedSemaphore`` is
    thread-safe and hands permits to waiters in (roughly) FIFO order.
    """

    def __init__(self, limit: int):
        self.limit = limit
        self.enabled = limit > 0
        self._semaphore = threading.BoundedSemaphore(limit) if self.enabled else None

    def __enter__(self) -> "PollingLimiter":
        if self._semaphore is not None:
            self._semaphore.acquire()
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        if self._semaphore is not None:
            self._semaphore.release()


class GlobalParams:
    app_version: str = os.environ.get("DBOS__APPVERSION", "")
    executor_id: str = os.environ.get("DBOS__VMID") or "local"
    # Set at launch from the configured application name; None outside an application.
    app_name: Optional[str] = None
    dbos_cloud: bool = os.environ.get("DBOS__CLOUD") == "true"
    try:
        # Only works on Python >= 3.8
        dbos_version = importlib.metadata.version("dbos")
    except importlib.metadata.PackageNotFoundError:
        # If package is not installed or during development
        dbos_version = "unknown"


# A "named" paramstyle keeps the preparer from doubling % in identifiers: these names go
# into sa.text(), whose own compilation doubles them for the pyformat driver.
# PGDialect's constructor is untyped in SQLAlchemy's annotations.
_identifier_preparer = PGDialect(  # type: ignore[no-untyped-call]
    paramstyle="named"
).identifier_preparer


def quote_identifier(name: str) -> str:
    """Quote a schema, table, or role name for interpolation into hand-built DDL.

    Escapes embedded quotes, which hand-written quoting around an f-string does not."""
    return _identifier_preparer.quote_identifier(name)


def quote_literal(value: str) -> str:
    """Quote a string as a SQL literal, as Postgres's quote_literal does, whatever
    standard_conforming_strings is."""
    if "\\" in value:
        return "E'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
    return "'" + value.replace("'", "''") + "'"


# libpq accepts these as URL query parameters. SQLAlchemy's hide_password
# masks only the userinfo password, so a log of the rendered URL would
# otherwise include them. Compared case-insensitively; the key spelling stays.
_SECRET_QUERY_KEYS = frozenset({"password", "sslpassword"})


def render_db_url(url: Union[str, URL]) -> str:
    """Render a database URL safe to log or put in an error message.

    ``URL.render_as_string(hide_password=True)`` masks the userinfo password.
    ``password`` and ``sslpassword`` query parameters are replaced with
    ``***`` as well. Every other parameter is left as SQLAlchemy renders it.
    """
    parsed = make_url(url)
    rendered = parsed.render_as_string(hide_password=True)
    base, separator, raw_query = rendered.partition("?")
    if not separator:
        return rendered
    masked: List[str] = []
    for part in raw_query.split("&"):
        key, eq, _value = part.partition("=")
        if eq and unquote_plus(key).lower() in _SECRET_QUERY_KEYS:
            masked.append(f"{key}=***")
        else:
            masked.append(part)
    return f"{base}?{'&'.join(masked)}"


def sqlstate(driver_error: Optional[BaseException]) -> Optional[str]:
    """A driver error's SQLSTATE, if the server sent one: psycopg and asyncpg report it as
    sqlstate, psycopg2 as pgcode, and pg8000 as field C of the server's message."""
    code: Any = getattr(driver_error, "sqlstate", None) or getattr(
        driver_error, "pgcode", None
    )
    if code is None and driver_error is not None and driver_error.args:
        fields = driver_error.args[0]
        if isinstance(fields, dict):
            code = fields.get("C")
    return code if isinstance(code, str) else None


def retriable_postgres_exception(e: Exception) -> bool:
    if not isinstance(e, DBAPIError):
        return False
    if e.connection_invalidated:
        return True
    pgcode = sqlstate(e.orig) or ""
    # The server ended a session left idle in a transaction; the transaction rolled back, so rerun it.
    if pgcode == "25P03":
        return True
    # Through any other driver, these codes may be permanent: CockroachDB's 08P01 is an oversized message.
    if type(e.orig).__module__.partition(".")[0] not in ("psycopg", "pg8000"):
        return False
    # Only client-side failures go by class and text, as a server's message can quote program data.
    class_names = {c.__name__ for c in type(e.orig).__mro__}
    if "OperationalError" in class_names:
        # Any client-side failure to connect, such as a host name that does not resolve yet
        if not pgcode and e.statement is None:
            return True
        # Failure to establish connection
        if "connection failed" in str(e.orig):
            return True
        # Error within database transaction
        if "server closed the connection unexpectedly" in str(e.orig):
            return True
        # Connection timeout
        if "ConnectionTimeout" in class_names:
            return True
    # Query canceled (a statement timeout or an explicit cancel); retrying would undo it
    if pgcode == "57014":
        return False
    return (
        # Deadlock detected; the transaction rolled back, so rerun it
        pgcode == "40P01"
        # Insufficient resources
        or pgcode.startswith("53")
        # Connection exception
        or pgcode.startswith("08")
        # Operator intervention
        or pgcode.startswith("57")
    )


def serialization_failure(e: Exception) -> bool:
    """Whether e is a database error with SQLSTATE 40001."""
    return isinstance(e, DBAPIError) and sqlstate(e.orig) == "40001"


def retriable_sqlite_exception(e: Exception) -> bool:
    orig = getattr(e, "orig", None)
    if "database is locked" in str(e if orig is None else orig):
        return True
    return False


def generate_uuid() -> str:
    if sys.version_info >= (3, 14):
        return str(uuid.uuid7())
    else:
        return str(uuid.uuid4())

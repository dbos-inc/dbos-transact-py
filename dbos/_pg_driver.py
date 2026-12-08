"""The Postgres drivers DBOS runs on: psycopg, or pg8000 where a URL or engine names it."""

import selectors
from collections import deque
from contextlib import contextmanager
from typing import (
    Any,
    Dict,
    Generator,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
)

import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from ._error import DBOSInitializationError

PSYCOPG = "postgresql+psycopg"
PG8000 = "postgresql+pg8000"

# The longest a pg8000 listener waits before reading, in case a notification is already buffered.
PG8000_LISTEN_WAIT_SEC = 1.0


def postgres_url(url: Union[str, sa.URL]) -> sa.URL:
    """The URL on the driver DBOS runs it with: pg8000 if it names that, else psycopg."""
    parsed = sa.make_url(url)
    if parsed.drivername == PG8000:
        return parsed
    return parsed.set(drivername=PSYCOPG)


@contextmanager
def _explain_missing_driver(psycopg_alternative: str) -> Generator[None, None, None]:
    try:
        yield
    except ModuleNotFoundError as e:
        if e.name == "psycopg":
            raise DBOSInitializationError(
                f"The psycopg driver is not installed. Install it, or {psycopg_alternative}."
            ) from e
        if e.name == "pg8000":
            raise DBOSInitializationError(
                "The pg8000 driver is not installed. Install dbos[pg8000]."
            ) from e
        raise


def create_postgres_engine(url: sa.URL, **engine_kwargs: Any) -> sa.Engine:
    connect_args = engine_kwargs.get("connect_args") or {}
    if url.drivername == PG8000 and (
        "sslmode" in url.query or "sslmode" in connect_args
    ):
        raise DBOSInitializationError(
            "pg8000 does not support sslmode. Pass an ssl_context in the engine's connect_args instead."
        )
    with _explain_missing_driver(
        f"install dbos[pg8000] and begin the database URL with {PG8000}://"
    ):
        return prepare_engine(sa.create_engine(url, **engine_kwargs))


def create_async_postgres_engine(
    url: Union[str, sa.URL], **engine_kwargs: Any
) -> AsyncEngine:
    """Always on psycopg, as pg8000 has no async API."""
    with _explain_missing_driver("pass in an engine for another async driver"):
        return create_async_engine(
            sa.make_url(url).set(drivername=PSYCOPG), **engine_kwargs
        )


def prepare_engine(engine: sa.Engine) -> sa.Engine:
    """Give a pg8000 engine the behavior DBOS relies on; leaves any other driver's alone."""
    if engine.dialect.driver == "pg8000":
        engine.dialect.do_ping = _pg8000_ping  # type: ignore[method-assign,assignment]
        # A caller's engine may be shared by several DBOS objects.
        if not event.contains(engine, "do_connect", _pg8000_connect):
            event.listen(engine, "do_connect", _pg8000_connect)
    return engine


def _pg8000_ping(dbapi_conn: Any) -> bool:
    """Ping in autocommit. SQLAlchemy's own ping leaves a transaction open, and an
    AUTOCOMMIT write then runs inside it and is rolled back with it."""
    autocommit = dbapi_conn.autocommit
    dbapi_conn.autocommit = True
    cursor = dbapi_conn.cursor()
    try:
        cursor.execute("SELECT 1")
    finally:
        cursor.close()
        dbapi_conn.autocommit = autocommit
    return True


def _pg8000_connect(
    dialect: sa.Dialect,
    connection_record: Any,
    cargs: Sequence[Any],
    cparams: Dict[str, Any],
) -> Any:
    """Connect as psycopg does: connect_timeout bounds only connecting, and any failure is
    a retriable OperationalError. pg8000 lets some through as bare OSErrors."""
    # A copy, as some SQLAlchemy versions pass the same dict for every connection.
    params = dict(cparams)
    # As in psycopg, zero is no timeout.
    connect_timeout = float(params.pop("connect_timeout", None) or 0)
    # pg8000's own timeout bounds every read, so a caller who set it keeps it.
    bounds_connect = connect_timeout > 0 and "timeout" not in params
    if bounds_connect:
        params["timeout"] = connect_timeout
    dbapi: Any = dialect.loaded_dbapi
    try:
        conn = dbapi.connect(*cargs, **params)
    except (OSError, dbapi.Error) as e:
        raise dbapi.OperationalError(f"connection failed: {e}") from e
    if bounds_connect:
        conn._usock.settimeout(None)
    return conn


def listen(driver: str, dbapi_conn: Any, channels: List[str]) -> None:
    """Subscribe a connection to notification channels."""
    dbapi_conn.autocommit = True
    if driver == "pg8000":
        # pg8000's own holds only the last 100.
        dbapi_conn.notifications = deque()
    cursor = dbapi_conn.cursor()
    for channel in channels:
        cursor.execute(f"LISTEN {channel}")
    cursor.close()


def notifications(driver: str, dbapi_conn: Any) -> Iterator[Tuple[str, Optional[str]]]:
    """Wait for notifications, yielding each one's channel and payload. May end with none;
    call again for more."""
    if driver != "pg8000":
        for notify in dbapi_conn.notifies():
            yield notify.channel, notify.payload
        return
    with selectors.DefaultSelector() as selector:
        selector.register(dbapi_conn._usock, selectors.EVENT_READ)
        selector.select(PG8000_LISTEN_WAIT_SEC)
    # pg8000 reads notifications only while running a statement.
    cursor = dbapi_conn.cursor()
    cursor.execute("")
    cursor.close()
    while dbapi_conn.notifications:
        _, channel, payload = dbapi_conn.notifications.popleft()
        yield channel, payload

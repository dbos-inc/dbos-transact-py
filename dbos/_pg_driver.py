"""The Postgres drivers DBOS runs on: psycopg, or pg8000 where a URL or engine names it."""

import selectors
import socket
from collections import deque
from contextlib import contextmanager, suppress
from functools import partial
from typing import (
    Any,
    Callable,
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
# How long pg8000 may take to connect if not told: as long as psycopg, rather than forever.
PG8000_CONNECT_TIMEOUT_SEC = 130.0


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
    dialect: Any = engine.dialect
    # Once each: a caller may pass DBOS an engine several times, or copies sharing a dialect.
    if dialect.driver == "pg8000" and dialect.do_ping is not _pg8000_ping:
        dialect.do_ping = _pg8000_ping
        dialect.do_begin = _pg8000_begin
        dialect.do_close = _pg8000_close
        dialect.is_disconnect = _pg8000_is_disconnect
        dialect.set_isolation_level = _pg8000_set_isolation_level
        dialect.reset_isolation_level = partial(_pg8000_reset_isolation_level, dialect)
        event.listen(engine, "do_connect", _pg8000_connect)
        # First, so it covers what other listeners run on the new connection.
        event.listen(engine, "connect", _pg8000_connected, insert=True)
        event.listen(engine, "handle_error", _pg8000_handle_error)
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
    # As in psycopg, zero or less means the default.
    connect_timeout = float(params.pop("connect_timeout", None) or 0)
    if connect_timeout <= 0:
        connect_timeout = PG8000_CONNECT_TIMEOUT_SEC
    # pg8000's own timeout bounds every read, so a caller who set it keeps it.
    bounds_connect = "timeout" not in params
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


def _pg8000_connected(dbapi_conn: Any, connection_record: Any) -> None:
    """Correct how a new pg8000 connection runs statements."""
    # Imported here, as pg8000 may not be installed.
    from pg8000 import DatabaseError, InterfaceError

    handle_messages = dbapi_conn.handle_messages

    def handle_messages_or_disconnect(context: Any) -> None:
        """Raise any network error as a disconnect. pg8000 lets some through as bare
        OSErrors, which neither the ping nor db_retry handles."""
        try:
            handle_messages(context)
        except (OSError, InterfaceError) as e:
            # The text by which SQLAlchemy knows a disconnect.
            message = "network error"
            if isinstance(e, InterfaceError) and str(e) != message:
                raise
            # The server may have said why it ended the session.
            if isinstance(context.error, DatabaseError):
                error = context.error.args[0]
                # Poolers may send only S, which Postgres may translate.
                if error.get("V", error.get("S")) == "FATAL":
                    message = f"{message}: {error.get('M')}"
            raise InterfaceError(message) from e

    dbapi_conn.handle_messages = handle_messages_or_disconnect
    dbapi_conn.execute_unnamed = partial(
        _pg8000_execute_unnamed, dbapi_conn, dbapi_conn.execute_unnamed
    )
    dbapi_conn.register_out_adapter(list, _pg8000_array)
    execute_simple = dbapi_conn.execute_simple

    def execute_simple_at_level(statement: str) -> Any:
        """Begin pg8000's transactions at the connection's isolation level."""
        if statement == "begin transaction":
            level = getattr(dbapi_conn, "_dbos_isolation_level", None)
            dbapi_conn._dbos_begun_level = level
            if level is not None:
                statement = f"{statement} isolation level {level}"
        return execute_simple(statement)

    dbapi_conn.execute_simple = execute_simple_at_level
    # A transaction pooler may give any connection the listener's notifications.
    _pg8000_decode_notifications(dbapi_conn)


def _pg8000_decode_notifications(dbapi_conn: Any) -> None:
    """Take notifications in the connection's encoding. pg8000 fails on any not in ASCII."""

    def on_notification(data: bytes, context: Any) -> None:
        # A four-byte process ID, then two null-terminated strings.
        text = data[4:-1].decode(dbapi_conn._client_encoding, errors="replace")
        channel, payload = text.split("\0")
        pid = int.from_bytes(data[:4], "big")
        dbapi_conn.notifications.append((pid, channel, payload))

    dbapi_conn.message_types[b"A"] = on_notification


def _pg8000_close(dbapi_conn: Any) -> None:
    """Close a connection that may be lost already, which pg8000's own close raises for."""
    from pg8000 import InterfaceError

    stream = dbapi_conn._sock
    with suppress(InterfaceError):
        dbapi_conn.close()
    if stream is not None:
        # It may hold what could not be sent, which Python would complain of on collecting it.
        with suppress(OSError, ValueError):
            stream.close()


def _pg8000_execute_unnamed(
    dbapi_conn: Any,
    execute_unnamed: Callable[..., Any],
    statement: str,
    vals: Sequence[Any] = (),
    oids: Sequence[int] = (),
    stream: Any = None,
) -> Any:
    """Run a statement in one round trip. pg8000 takes three, and in autocommit a
    transaction-pooling proxy may change sessions between them."""
    from pg8000.converters import make_params
    from pg8000.core import NULL_BYTE, SYNC_MSG, Context, _flush, _write

    if stream is not None:
        # A COPY.
        return execute_unnamed(statement, vals=vals, oids=oids, stream=stream)
    if not vals:
        # A commit or rollback. Sent in parts, a commit may succeed without the server saying so.
        return dbapi_conn.execute_simple(statement)
    context = Context(statement)
    params = make_params(dbapi_conn.py_types, vals)
    dbapi_conn.send_PARSE(NULL_BYTE, statement, oids)
    dbapi_conn.send_DESCRIBE_STATEMENT(NULL_BYTE)
    dbapi_conn.send_BIND(NULL_BYTE, params)
    dbapi_conn.send_EXECUTE()
    _write(dbapi_conn._sock, SYNC_MSG)
    _flush(dbapi_conn._sock)
    dbapi_conn.handle_messages(context)
    return context


def _pg8000_array(values: List[Any]) -> str:
    """A list as a Postgres array. pg8000 leaves the string "null" unquoted, making it NULL."""
    from pg8000.converters import array_out

    def element(value: Any) -> Any:
        if isinstance(value, list):
            return _pg8000_array(value)
        if isinstance(value, str) and value.lower() == "null":
            return '"' + value + '"'
        return array_out(value)

    return "{" + ",".join(element(value) for value in values) + "}"


def _pg8000_is_disconnect(error: Any, connection: Any, cursor: Any) -> bool:
    """Whether an error means the connection is lost. SQLAlchemy goes by any error's text,
    but a server's, which pg8000 gives as a dict, can quote program data."""
    message = error.args[0] if error.args else None
    return isinstance(message, str) and (
        "network error" in message or "connection is closed" in message
    )


def _pg8000_handle_error(context: Any) -> None:
    """Discard a connection whose statement failed in Python, as on an unencodable string:
    pg8000 leaves replies unread, which the next statement would take as its own."""
    # A statement with no execution context was never sent. With no statement, it is a commit or rollback.
    sent = context.execution_context is not None or context.statement is None
    if sent and not isinstance(
        context.original_exception, context.dialect.loaded_dbapi.Error
    ):
        context.is_disconnect = True
        # The pool's other connections are sound.
        context.invalidate_pool_on_disconnect = False


def _pg8000_set_isolation_level(dbapi_conn: Any, level: Optional[str]) -> None:
    """Note the level to begin transactions at. SQLAlchemy would send it to the server here,
    where it handles no errors: a lost connection would leak its place in the pool."""
    level = level.replace("_", " ").upper() if level is not None else None
    dbapi_conn.autocommit = level == "AUTOCOMMIT"
    dbapi_conn._dbos_isolation_level = None if level == "AUTOCOMMIT" else level


def _pg8000_reset_isolation_level(dialect: Any, dbapi_conn: Any) -> None:
    """Return to the level the engine was created with, or else the server's default."""
    _pg8000_set_isolation_level(dbapi_conn, dialect._on_connect_isolation_level)


def _pg8000_begin(dbapi_conn: Any) -> None:
    """Set a new transaction's isolation level, if the connection was given one."""
    level = getattr(dbapi_conn, "_dbos_isolation_level", None)
    # A begin listener may have begun it already, at that level, and run a query, after which it cannot be set.
    begun = dbapi_conn._in_transaction and (
        getattr(dbapi_conn, "_dbos_begun_level", None) == level
    )
    if level is not None and not begun:
        cursor = dbapi_conn.cursor()
        cursor.execute(f"SET TRANSACTION ISOLATION LEVEL {level}")
        cursor.close()


def listen(driver: str, dbapi_conn: Any, channels: List[str]) -> None:
    """Subscribe a connection to notification channels."""
    dbapi_conn.autocommit = True
    if driver == "pg8000":
        # pg8000's own holds only the last 100.
        dbapi_conn.notifications = deque()
        _pg8000_decode_notifications(dbapi_conn)
    cursor = dbapi_conn.cursor()
    for channel in channels:
        cursor.execute(f"LISTEN {channel}")
    cursor.close()


def close_listener(driver: str, dbapi_conn: Any) -> None:
    """Close a listening connection, ending any wait on it in another thread."""
    if driver != "pg8000":
        dbapi_conn.close()
        return
    if dbapi_conn._usock is not None:
        # Closing alone leaves a thread reading from it waiting.
        with suppress(OSError):
            dbapi_conn._usock.shutdown(socket.SHUT_RDWR)
    _pg8000_close(dbapi_conn)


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

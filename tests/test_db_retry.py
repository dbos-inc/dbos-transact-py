import asyncio
import logging
import socket
import sqlite3
import threading
import time
import types
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any, Callable, Dict, Iterator

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.exc import DBAPIError, InvalidRequestError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from dbos import DBOS
from dbos._logger import dbos_logger
from dbos._pg_driver import create_async_postgres_engine, create_postgres_engine
from dbos._serialization import DefaultSerializer
from dbos._sys_db import OperationResultInternal, SystemDatabase, db_retry
from dbos._utils import retriable_postgres_exception
from tests.conftest import driver_operational_error, retry_until_success

_POOL_EXHAUSTED = "Database connection pool exhausted:"
_CONNECTION_FAILED = "Database connection failed:"


@contextmanager
def _system_database(
    path: Path, *, retry_connection_errors: bool = True
) -> Iterator[SystemDatabase]:
    database = SystemDatabase.create(
        f"sqlite:///{path}",
        engine_kwargs={"pool_size": 1, "max_overflow": 0, "pool_timeout": 0.05},
        engine=None,
        schema=None,
        serializer=DefaultSerializer(),
        executor_id="test",
        use_listen_notify=False,
        retry_connection_errors=retry_connection_errors,
    )
    try:
        database.run_migrations()
        with closing(sqlite3.connect(path)) as connection, connection:
            connection.execute(
                "INSERT INTO workflow_status "
                "(workflow_uuid, status, name, created_at, updated_at, priority, owner_xid) "
                "VALUES ('workflow', 'PENDING', 'agent', 1, 1, 0, 'owner')"
            )
        yield database
    finally:
        database.destroy()


def _checkpoint() -> OperationResultInternal:
    return {
        "workflow_uuid": "workflow",
        "function_id": 1,
        "function_name": "answer",
        "output": DefaultSerializer().serialize(42),
        "error": None,
        "serialization": "py_pickle",
        "started_at_epoch_ms": 1,
        "child_workflow_id": None,
    }


def _checkpoint_count(path: Path) -> int:
    # Use a separate sqlite3 connection, independent of the exhausted DBOS pool.
    with closing(sqlite3.connect(path)) as connection:
        return int(
            connection.execute("SELECT count(*) FROM operation_outputs").fetchone()[0]
        )


class _RetrySignal(logging.Handler):
    def __init__(self, event: threading.Event, prefix: str) -> None:
        super().__init__()
        self.event = event
        self.prefix = prefix
        self.retries = 0

    def emit(self, record: logging.LogRecord) -> None:
        if record.getMessage().startswith(self.prefix):
            self.retries += 1
            self.event.set()


@pytest.mark.parametrize("operation", ["cancelled_ids", "checkpoint"])
@pytest.mark.parametrize("retry_connection_errors", [True, False])
def test_pool_checkout_timeout(
    tmp_path: Path, operation: str, retry_connection_errors: bool
) -> None:
    """A temporary shortage of pool slots retries unless explicitly opted out."""
    path = tmp_path / "pool.sqlite"
    signal = threading.Event()
    observer = _RetrySignal(signal, _POOL_EXHAUSTED)
    with _system_database(
        path, retry_connection_errors=retry_connection_errors
    ) as database:
        if operation == "cancelled_ids":
            with closing(sqlite3.connect(path)) as connection, connection:
                connection.execute("UPDATE workflow_status SET status = 'CANCELLED'")
        dbos_logger.addHandler(observer)
        try:
            with ThreadPoolExecutor(max_workers=1) as executor:
                # Exhaust the real pool before calling either decorated DBOS operation.
                held = database.engine.connect()

                def run() -> object:
                    try:
                        if operation == "cancelled_ids":
                            return database.get_cancelled_workflow_ids(["workflow"])
                        database.record_operation_result(
                            _checkpoint(), owner_xid="owner"
                        )
                        return None
                    finally:
                        # Also wake the test if a pool timeout incorrectly escapes.
                        signal.set()

                future = executor.submit(run)
                try:
                    assert signal.wait(5), "Neither a retry nor completion was observed"
                    if retry_connection_errors:
                        assert (
                            observer.retries > 0
                        ), "Pool timeout escaped without retrying"
                        assert (
                            not future.done()
                        ), "Operation finished while the pool was held"
                        assert _checkpoint_count(path) == 0
                    else:
                        with pytest.raises(PoolTimeoutError):
                            future.result(timeout=5)
                        assert observer.retries == 0
                        assert _checkpoint_count(path) == 0
                finally:
                    # Release even on a failed assertion so a retrying worker cannot leak.
                    held.close()

                if retry_connection_errors:
                    result = future.result(timeout=5)
                    if operation == "cancelled_ids":
                        assert result == {"workflow"}
                    else:
                        assert result is None
                        assert _checkpoint_count(path) == 1
                        with closing(sqlite3.connect(path)) as connection:
                            row = connection.execute(
                                "SELECT output FROM operation_outputs"
                            ).fetchone()
                        assert DefaultSerializer().deserialize(row[0]) == 42
        finally:
            dbos_logger.removeHandler(observer)


def test_sqlite_lock_still_retries_when_connection_retries_disabled(
    tmp_path: Path,
) -> None:
    """The connection-error opt-out must not disable existing SQLite lock retries."""
    path = tmp_path / "locked.sqlite"
    signal = threading.Event()
    observer = _RetrySignal(signal, _CONNECTION_FAILED)
    with _system_database(path, retry_connection_errors=False) as database:

        # Runs after DBOS's own connect hook, so every new connection fails fast on the lock.
        @event.listens_for(database.engine, "connect")
        def short_busy_timeout(dbapi_conn: Any, connection_record: Any) -> None:
            dbapi_conn.execute("PRAGMA busy_timeout=5")

        # Drop connections opened before the hook was registered.
        database.engine.dispose()
        lock = sqlite3.connect(path)
        lock.execute("BEGIN IMMEDIATE")
        dbos_logger.addHandler(observer)
        try:
            with ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(
                    database.record_operation_result, _checkpoint(), owner_xid="owner"
                )
                try:
                    assert signal.wait(5), "The actual SQLite lock was not retried"
                    assert observer.retries > 0
                    assert not future.done()
                    assert _checkpoint_count(path) == 0
                finally:
                    lock.rollback()
                    lock.close()
                future.result(timeout=5)
                assert _checkpoint_count(path) == 1
        finally:
            dbos_logger.removeHandler(observer)


@pytest.mark.parametrize(
    "error",
    [
        TimeoutError("business timeout"),
        ValueError("invalid value"),
        InvalidRequestError("invalid request"),
    ],
)
def test_db_retry_does_not_retry_other_errors(error: Exception) -> None:
    calls = 0

    @db_retry(initial_backoff=0, max_backoff=0)
    def fail() -> None:
        nonlocal calls
        calls += 1
        if calls > 1:
            raise AssertionError("A non-retriable error was retried")
        raise error

    with pytest.raises(type(error)) as raised:
        fail()
    assert raised.value is error
    assert calls == 1


class _DriverError(Exception):
    """A driver error carrying a SQLSTATE, as psycopg (sqlstate) or psycopg2 (pgcode) do."""

    def __init__(self, attr: str, code: str) -> None:
        super().__init__(f"{attr}={code}")
        setattr(self, attr, code)


@pytest.mark.parametrize("attr", ["sqlstate", "pgcode"])
@pytest.mark.parametrize("cockroach", [True, False])
def test_db_retry_reruns_cockroach_serialization_failures(
    attr: str, cockroach: bool
) -> None:
    # Retried even with connection retries off: a lost serialization race isn't a connection error.
    db = types.SimpleNamespace(
        _is_cockroach=cockroach, _is_sqlite=False, _retry_connection_errors=False
    )
    calls = 0

    @db_retry(initial_backoff=0, max_backoff=0, sys_db=db)  # type: ignore[arg-type]
    def conflicted() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise DBAPIError("COMMIT", {}, _DriverError(attr, "40001"))
        return "done"

    if cockroach:
        assert conflicted() == "done"
        assert calls == 2
    else:
        # On Postgres a 40001 is the caller's to handle, as before.
        with pytest.raises(DBAPIError):
            conflicted()
        assert calls == 1


@pytest.mark.parametrize("attr", ["sqlstate", "pgcode"])
@pytest.mark.parametrize("code", ["08P01", "53200", "57P01", "40P01"])
def test_other_drivers_errors_are_retriable_only_if_disconnected(
    attr: str, code: str
) -> None:
    """CockroachDB, through psycopg2, reports a message over its size limit as 08P01 and a
    query over its memory budget as 53200, which would be retried forever."""
    orig = _DriverError(attr, code)
    assert not retriable_postgres_exception(DBAPIError("SELECT 1", {}, orig))
    lost = DBAPIError("SELECT 1", {}, orig, connection_invalidated=True)
    assert retriable_postgres_exception(lost)


def _upsert_queue(database: SystemDatabase, name: str) -> bool:
    return database.upsert_queue(
        name=name,
        concurrency=None,
        worker_concurrency=None,
        rate_limit_max=None,
        rate_limit_period_sec=None,
        polling_interval_sec=1.0,
        update_existing=True,
    )


_QUEUE_AND_VERSION_OPERATIONS: Dict[str, Callable[[SystemDatabase], Any]] = {
    "upsert_queue": lambda db: _upsert_queue(db, "other-queue"),
    "get_queue": lambda db: db.get_queue("queue"),
    "list_queues": lambda db: db.list_queues(),
    "update_queue": lambda db: db.update_queue("queue", {"concurrency": 2}),
    "delete_queue": lambda db: db.delete_queue("queue"),
    "list_application_versions": lambda db: db.list_application_versions(),
    "rename_application": lambda db: db.rename_application("old-app", "new-app"),
}


@pytest.mark.parametrize("operation", list(_QUEUE_AND_VERSION_OPERATIONS))
def test_queue_version_and_rename_operations_retry_a_dropped_connection(
    tmp_path: Path, operation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("dbos._sys_db.time.sleep", lambda seconds: None)
    with _system_database(tmp_path / "dropped.sqlite") as database:
        _upsert_queue(database, "queue")
        drops = [1]

        @event.listens_for(database.engine, "before_cursor_execute")
        def drop_once(*args: Any) -> None:
            if drops[0] > 0:
                drops[0] -= 1
                raise DBAPIError(
                    "SELECT 1",
                    None,
                    Exception("connection dropped"),
                    connection_invalidated=True,
                )

        _QUEUE_AND_VERSION_OPERATIONS[operation](database)
        assert drops == [0]


def test_get_queue_does_not_retry_in_a_callers_transaction(tmp_path: Path) -> None:
    with _system_database(tmp_path / "caller.sqlite") as database:
        with database.engine.begin() as c:

            @event.listens_for(database.engine, "before_cursor_execute")
            def drop(*args: Any) -> None:
                raise DBAPIError(
                    "SELECT 1",
                    None,
                    Exception("connection dropped"),
                    connection_invalidated=True,
                )

            with pytest.raises(DBAPIError):
                database.get_queue("queue", conn=c)
            event.remove(database.engine, "before_cursor_execute", drop)


def _unresolvable(*args: Any, **kwargs: Any) -> Any:
    raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")


@pytest.mark.parametrize("asynchronous", [False, True])
def test_host_name_lookup_failure_is_retriable(
    asynchronous: bool, skip_with_pg8000: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """psycopg resolves the host itself, failing with no SQLSTATE and no "connection failed"."""
    monkeypatch.setattr(socket, "getaddrinfo", _unresolvable)
    url = "postgresql+psycopg://u:p@db.example:5432/d"
    with pytest.raises(OperationalError) as raised:
        if asynchronous:
            async_engine = create_async_postgres_engine(url)

            async def connect() -> None:
                try:
                    async with async_engine.connect():
                        pass
                finally:
                    await async_engine.dispose()

            asyncio.run(connect())
        else:
            engine = create_postgres_engine(sa.make_url(url))
            try:
                engine.connect()
            finally:
                engine.dispose()
    assert raised.value.statement is None
    assert retriable_postgres_exception(raised.value)


def test_client_errors_during_a_statement_are_retriable_only_if_disconnected() -> None:
    orig = driver_operational_error("the connection is closed")
    assert not retriable_postgres_exception(OperationalError("SELECT 1", {}, orig))
    lost = OperationalError("SELECT 1", {}, orig, connection_invalidated=True)
    assert retriable_postgres_exception(lost)


def test_workflow_survives_host_name_lookup_failure(
    dbos: DBOS, skip_with_sqlite: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A system database host that briefly stops resolving pauses a workflow rather than stranding it."""
    host = dbos._sys_db.engine.url.host
    lookup = socket.getaddrinfo
    workflow_thread: list[threading.Thread] = []
    outage_until = [0.0]
    failures = [0]

    def flaky(name: Any, *args: Any, **kwargs: Any) -> Any:
        # Every thread's lookup fails until the workflow's own has, so no other thread refills the pool first.
        if name == host and time.monotonic() < outage_until[0]:
            if threading.current_thread() in workflow_thread:
                failures[0] += 1
                outage_until[0] = 0.0
            _unresolvable()
        return lookup(name, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", flaky)

    @DBOS.step()
    def step(i: int) -> int:
        if i == 1:
            workflow_thread.append(threading.current_thread())
            # Bounded, so a workflow that never reconnects fails the assertion rather than hanging.
            outage_until[0] = time.monotonic() + 10
            dbos._sys_db.engine.dispose()
        return i

    @DBOS.workflow()
    def workflow() -> list[int]:
        return [step(i) for i in range(3)]

    handle = DBOS.start_workflow(workflow)

    def succeeded() -> None:
        assert handle.get_status().status == "SUCCESS"

    retry_until_success(succeeded, interval=0.5, max_attempts=30)
    assert handle.get_result() == [0, 1, 2]
    assert failures == [1]

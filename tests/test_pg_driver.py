"""pg8000 as the Postgres driver, and dbos without psycopg. These run wherever Postgres does;
setting DBOS_DATABASE=PG8000 runs the whole suite on pg8000."""

import gc
import os
import random
import select
import socket
import struct
import subprocess
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, Generator, Iterator, List, Set, Tuple, cast

import pg8000
import pytest
import sqlalchemy as sa
from sqlalchemy import event as sa_event
from sqlalchemy.exc import DBAPIError, OperationalError, StatementError

from dbos import DBOS, DBOSConfig, SetWorkflowID, SQLAlchemyDatasource
from dbos._error import DBOSInitializationError
from dbos._pg_driver import (
    PG8000,
    PSYCOPG,
    close_listener,
    create_postgres_engine,
    listen,
    notifications,
    postgres_url,
    prepare_engine,
)
from dbos._sys_db_postgres import PostgresSystemDatabase
from dbos._utils import retriable_postgres_exception, sqlstate
from tests.conftest import postgres_urls, retry_until_success, wait_for_listener


def _pg8000_url() -> sa.URL:
    return sa.make_url(postgres_urls()[1]).set(drivername=PG8000)


@pytest.fixture()
def pg8000_engine(
    skip_with_sqlite: None, skip_with_sharding: None, migrated_system_database: None
) -> Generator[sa.Engine, None, None]:
    """A pg8000 engine configured as the system database's is, with one connection."""
    engine = create_postgres_engine(
        _pg8000_url(),
        pool_pre_ping=True,
        pool_size=1,
        max_overflow=0,
        connect_args={"connect_timeout": 1},
    )
    yield engine
    engine.dispose()


def test_dbos_runs_without_psycopg(tmp_path: Path) -> None:
    script = os.path.join(os.path.dirname(__file__), "psycopg_absent_script.py")
    result = subprocess.run(
        [sys.executable, script, str(tmp_path / "no_psycopg.sqlite")],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, f"{result.stdout}\n{result.stderr}"
    assert "OK" in result.stdout


def test_only_pg8000_is_kept_from_a_url() -> None:
    """Every other driver becomes psycopg, so a URL shared with other tools still works."""
    assert postgres_url("postgresql+pg8000://u:p@h/d").drivername == PG8000
    for driver in (
        "postgres",
        "postgresql",
        "postgresql+psycopg",
        "postgresql+psycopg2",
        "postgresql+asyncpg",
    ):
        url = postgres_url(f"{driver}://u:p@h/d?connect_timeout=5")
        assert url == sa.make_url(f"{PSYCOPG}://u:p@h/d?connect_timeout=5")


def test_pg8000_rejects_sslmode() -> None:
    with pytest.raises(DBOSInitializationError, match="ssl_context"):
        create_postgres_engine(sa.make_url(f"{PG8000}://u:p@h/d?sslmode=require"))
    with pytest.raises(DBOSInitializationError, match="ssl_context"):
        create_postgres_engine(
            sa.make_url(f"{PG8000}://u:p@h/d"), connect_args={"sslmode": "require"}
        )


@pytest.mark.parametrize(
    "code,retriable",
    [
        ("08006", True),
        # PgBouncer's, while it waits for Postgres to come back.
        ("08P01", True),
        ("25P03", True),
        ("40P01", True),
        ("53300", True),
        ("57P01", True),
        ("57014", False),
        ("40001", False),
        ("23505", False),
    ],
)
def test_pg8000_server_errors_are_classified_by_sqlstate(
    code: str, retriable: bool
) -> None:
    # The message must not matter: it can quote program data.
    orig = pg8000.ProgrammingError({"C": code, "M": "connection failed"})
    assert sqlstate(orig) == code
    error = DBAPIError.instance("SELECT 1", {}, orig, pg8000.Error)
    assert isinstance(error, DBAPIError)
    assert retriable_postgres_exception(error) is retriable


def test_sqlstate_of_errors_without_one() -> None:
    for error in (None, ValueError(), ValueError("x"), pg8000.InterfaceError("x")):
        assert sqlstate(error) is None


def test_pg8000_autocommit_writes_survive_the_ping(pg8000_engine: sa.Engine) -> None:
    """SQLAlchemy's ping opens a transaction on pg8000, which would swallow AUTOCOMMIT writes."""
    with pg8000_engine.begin() as c:
        c.execute(sa.text("CREATE TEMP TABLE ping_test (x INT)"))
    for i in range(3):
        with pg8000_engine.connect() as c:
            c.execution_options(isolation_level="AUTOCOMMIT")
            c.execute(sa.text("INSERT INTO ping_test VALUES (:x)"), {"x": i})
    with pg8000_engine.connect() as c:
        assert c.execute(sa.text("SELECT count(*) FROM ping_test")).scalar() == 3
        pid = c.execute(sa.text("SELECT pg_backend_pid()")).scalar()

    # It still replaces a connection lost while pooled.
    killer = create_postgres_engine(_pg8000_url())
    with killer.begin() as c:
        c.execute(sa.text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
    killer.dispose()

    def reconnected() -> None:
        with pg8000_engine.connect() as c:
            assert c.execute(sa.text("SELECT pg_backend_pid()")).scalar() != pid

    retry_until_success(reconnected, interval=0.1)


def test_pg8000_connect_timeout_only_bounds_connecting(
    pg8000_engine: sa.Engine,
) -> None:
    # Every connection, not just the first.
    for _ in range(2):
        with pg8000_engine.connect() as c:
            c.execute(sa.text("SELECT pg_sleep(1.5)"))
        pg8000_engine.dispose()


@contextmanager
def _broken_server(mode: str) -> Iterator[int]:
    """A port that accepts connections and then fails them."""
    server = socket.create_server(("127.0.0.1", 0))
    held: List[socket.socket] = []

    def serve() -> None:
        while True:
            try:
                conn, _ = server.accept()
            except OSError:
                return
            if mode == "hang":
                held.append(conn)
                continue
            if mode == "reset":
                linger = struct.pack("ii", 1, 0)
                conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
            elif mode == "tls":
                # Agree to TLS, then leave.
                conn.recv(8)
                conn.sendall(b"S")
            conn.close()

    threading.Thread(target=serve, daemon=True).start()
    try:
        yield server.getsockname()[1]
    finally:
        # Wakes the accept, which closing alone does not.
        server.shutdown(socket.SHUT_RDWR)
        server.close()
        for conn in held:
            conn.close()


@pytest.mark.parametrize("mode", ["close", "reset", "tls", "hang"])
def test_pg8000_connect_failures_are_retriable(mode: str) -> None:
    """pg8000 raises some of these as bare OSErrors, which db_retry would not retry."""
    with _broken_server(mode) as port:
        engine = create_postgres_engine(
            sa.make_url(f"{PG8000}://u:p@127.0.0.1:{port}/d"),
            connect_args={"connect_timeout": 1},
        )
        # The second connects as the first did.
        for _ in range(2):
            started = time.monotonic()
            with pytest.raises(OperationalError, match="connection failed") as raised:
                engine.connect()
            assert retriable_postgres_exception(raised.value)
            assert time.monotonic() - started < 10
        engine.dispose()


@pytest.mark.parametrize("connect_args", [{}, {"connect_timeout": 0}])
def test_pg8000_connecting_always_times_out(
    connect_args: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("dbos._pg_driver.PG8000_CONNECT_TIMEOUT_SEC", 1.0)
    with _broken_server("hang") as port:
        url = sa.make_url(f"{PG8000}://u:p@127.0.0.1:{port}/d")
        engine = create_postgres_engine(url, connect_args=connect_args)
        with pytest.raises(OperationalError, match="connection failed"):
            engine.connect()
        engine.dispose()


def test_prepare_engine_is_idempotent() -> None:
    """A caller may hand several DBOS objects the same engine."""
    with _broken_server("close") as port:
        engine = sa.create_engine(f"{PG8000}://u:p@127.0.0.1:{port}/d")
        for _ in range(3):
            assert prepare_engine(engine) is engine
        assert len(list(engine.dialect.dispatch.do_connect)) == 1
        assert len(list(engine.dialect.dispatch.handle_error)) == 1
        with pytest.raises(OperationalError):
            engine.connect()
        engine.dispose()


def test_prepare_engine_tells_engines_apart() -> None:
    """A copy of an engine shares its dialect, and a new engine may take the address of a
    copy already freed."""
    url = sa.make_url(f"{PG8000}://u:p@127.0.0.1/d")
    engine = create_postgres_engine(url)
    for _ in range(200):
        prepare_engine(engine.execution_options(stream_results=True))
        new_engine = create_postgres_engine(url)
        for prepared in (engine, new_engine):
            assert len(list(prepared.dialect.dispatch.handle_error)) == 1


def test_pg8000_commits_report_their_outcome(pg8000_engine: sa.Engine) -> None:
    """A session ended during a commit must not report failure once the commit is made."""
    table = f"commit_test_{uuid.uuid4().hex[:8]}"
    killer_engine = create_postgres_engine(_pg8000_url(), isolation_level="AUTOCOMMIT")
    with killer_engine.connect() as killer:
        killer.execute(sa.text(f"CREATE TABLE {table} (x INT)"))

        def end_session(pid: Any) -> None:
            time.sleep(random.uniform(0, 0.004))
            killer.execute(sa.text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})

        try:
            for i in range(30):
                with pg8000_engine.connect() as c:
                    pid = c.execute(sa.text("SELECT pg_backend_pid()")).scalar()
                    c.execute(sa.text(f"INSERT INTO {table} VALUES (:i)"), {"i": i})
                    ender = threading.Thread(target=end_session, args=(pid,))
                    ender.start()
                    try:
                        c.commit()
                        failed = False
                    except DBAPIError:
                        failed = True
                    ender.join()
                query = sa.text(f"SELECT count(*) FROM {table} WHERE x = :i")
                assert killer.execute(query, {"i": i}).scalar() == (0 if failed else 1)
        finally:
            killer.execute(sa.text(f"DROP TABLE {table}"))
    killer_engine.dispose()


@pytest.mark.parametrize("custom_engine", [False, True])
def test_dbos_on_pg8000(
    config: DBOSConfig,
    skip_with_sqlite: None,
    skip_with_sharding: None,
    migrated_system_database: None,
    custom_engine: bool,
) -> None:
    DBOS.destroy(destroy_registry=True)
    engine = sa.create_engine(_pg8000_url(), pool_pre_ping=True)
    if custom_engine:
        config["system_database_engine"] = engine
        config["system_database_url"] = None
    else:
        config["system_database_url"] = _pg8000_url().render_as_string(
            hide_password=False
        )
    dbos = DBOS(config=config)

    @DBOS.step()
    def step(x: int) -> int:
        return x + 1

    @DBOS.workflow()
    def workflow(x: int) -> Any:
        message = DBOS.recv("topic", timeout_seconds=60)
        DBOS.set_event("key", message)
        return [step(x), message]

    DBOS.launch()
    try:
        sys_db = cast(PostgresSystemDatabase, dbos._sys_db)
        assert sys_db.engine.dialect.driver == "pg8000"
        DBOS.register_queue("pg8000_queue", concurrency=1, polling_interval_sec=0.1)

        def check_workflow(i: int) -> None:
            # Well under the 60 seconds a missed notification would take.
            started = time.monotonic()
            with SetWorkflowID(str(uuid.uuid4())):
                handle = DBOS.enqueue_workflow("pg8000_queue", workflow, i)
            retry_until_success(
                lambda: _assert_waiting(sys_db, handle.workflow_id),
                interval=0.1,
                max_attempts=100,
            )
            DBOS.send(handle.workflow_id, f"message-{i}", "topic")
            assert DBOS.get_event(handle.workflow_id, "key") == f"message-{i}"
            assert handle.get_result() == [i + 1, f"message-{i}"]
            assert time.monotonic() - started < 30
            # Its outcome is in the database, not just in memory.
            retrieved = DBOS.retrieve_workflow(handle.workflow_id)  # type: ignore[var-annotated]
            assert retrieved.get_status().status == "SUCCESS"
            assert len(DBOS.list_workflow_steps(handle.workflow_id)) >= 3

        wait_for_listener(sys_db)
        check_workflow(0)

        # The listener recovers from a lost connection.
        assert sys_db.notification_conn is not None
        lost = cast(Any, sys_db.notification_conn.dbapi_connection)
        lost._usock.shutdown(socket.SHUT_RDWR)

        def relistened() -> None:
            with sys_db._listener_thread_lock:
                assert sys_db.notification_conn is not None
                assert sys_db.notification_conn.dbapi_connection not in (None, lost)

        retry_until_success(relistened, interval=0.1, max_attempts=100)
        check_workflow(1)
    finally:
        DBOS.destroy(destroy_registry=True)
        engine.dispose()


@contextmanager
def _resetting_proxy(url: sa.URL) -> Iterator[Tuple[sa.URL, Callable[[], None]]]:
    """A URL through a proxy, and a function that has every open connection reset when its
    client next sends on it."""
    server = socket.create_server(("127.0.0.1", 0))
    clients: Set[socket.socket] = set()
    doomed: Set[socket.socket] = set()

    def relay(client: socket.socket, upstream: socket.socket) -> None:
        with client, upstream:
            try:
                while True:
                    for source in select.select([client, upstream], [], [])[0]:
                        data = source.recv(65536)
                        if not data:
                            return
                        if source is client and client in doomed:
                            linger = struct.pack("ii", 1, 0)
                            client.setsockopt(
                                socket.SOL_SOCKET, socket.SO_LINGER, linger
                            )
                            return
                        (upstream if source is client else client).sendall(data)
            except OSError:
                return

    def serve() -> None:
        while True:
            try:
                client, _ = server.accept()
            except OSError:
                return
            upstream = socket.create_connection((url.host, url.port or 5432))
            clients.add(client)
            threading.Thread(target=relay, args=(client, upstream), daemon=True).start()

    threading.Thread(target=serve, daemon=True).start()
    try:
        yield (
            url.set(host="127.0.0.1", port=server.getsockname()[1]),
            lambda: doomed.update(clients),
        )
    finally:
        # Wakes the accept, which closing alone does not.
        server.shutdown(socket.SHUT_RDWR)
        server.close()


def test_pg8000_workflows_survive_resets(
    config: DBOSConfig,
    skip_with_sqlite: None,
    skip_with_sharding: None,
    migrated_system_database: None,
) -> None:
    """pg8000 raises a reset as a bare OSError, which would become the workflow's outcome."""
    DBOS.destroy(destroy_registry=True)
    with _resetting_proxy(_pg8000_url()) as (url, reset):
        config["system_database_url"] = url.render_as_string(hide_password=False)
        DBOS(config=config)
        runs = 0

        @DBOS.step()
        def step() -> None:
            nonlocal runs
            runs += 1
            reset()

        @DBOS.workflow()
        def workflow() -> str:
            # One reset before another step, and one before the outcome.
            step()
            step()
            return "done"

        DBOS.launch()
        try:
            for _ in range(3):
                handle = DBOS.start_workflow(workflow)
                assert handle.get_result() == "done"
                assert handle.get_status().status == "SUCCESS"
            assert runs == 6
        finally:
            DBOS.destroy(destroy_registry=True)


@pytest.mark.parametrize("isolation", ["READ COMMITTED", "AUTOCOMMIT"])
def test_pg8000_bad_values_do_not_mix_up_replies(
    pg8000_engine: sa.Engine, isolation: str
) -> None:
    """pg8000 leaves replies unread when a statement fails in Python, so the connection's
    next statement would take them for its own."""

    def check() -> None:
        for i in range(4):
            with pg8000_engine.connect() as c:
                query = sa.text("SELECT CAST(:i AS INT)")
                assert c.execute(query, {"i": i}).scalars().all() == [i]

    def undecodable(value: str) -> None:
        raise ValueError(value)

    check()
    # A parameter that cannot be encoded, and a row that cannot be decoded.
    for statement, params, error in (
        ("SELECT CAST(:v AS TEXT)", {"v": "\ud83d"}, UnicodeEncodeError),
        ("SELECT TIME '12:00'", {}, ValueError),
    ):
        # Its own error, which is not retried.
        with pytest.raises(error):
            with pg8000_engine.connect() as c:
                c.execution_options(isolation_level=isolation)
                dbapi_conn = cast(Any, c.connection.dbapi_connection)
                # The type's OID.
                dbapi_conn.register_in_adapter(1083, undecodable)
                c.execute(sa.text(statement), params)
        check()

    # A value SQLAlchemy itself refuses sends nothing, so its transaction goes on.
    with pg8000_engine.begin() as c:
        c.execute(sa.text("CREATE TEMP TABLE kept (x INT)"))
        with pytest.raises(StatementError):
            c.execute(sa.select(sa.literal(object(), sa.JSON)))
        assert c.execute(sa.text("SELECT count(*) FROM kept")).scalar() == 0


@pytest.mark.parametrize("end", ["commit", "rollback"])
def test_pg8000_failing_transaction_ends_do_not_mix_up_replies(
    pg8000_engine: sa.Engine, end: str
) -> None:
    """As above, where a signal handler raises as a commit or rollback awaits its reply."""

    class TimeLimit(Exception):
        pass

    def interrupt(data: bytes, context: Any) -> None:
        raise TimeLimit()

    with pg8000_engine.connect() as c:
        c.execute(sa.text("SELECT 1"))
        dbapi_conn = cast(Any, c.connection.dbapi_connection)
        # The reply that a command is complete.
        dbapi_conn.message_types[b"C"] = interrupt
        with pytest.raises(TimeLimit):
            getattr(c, end)()
    for i in range(4):
        with pg8000_engine.connect() as c:
            query = sa.text("SELECT CAST(:i AS INT)")
            assert c.execute(query, {"i": i}).scalars().all() == [i]


def _lose(dbapi_conn: Any) -> None:
    dbapi_conn._usock.shutdown(socket.SHUT_RDWR)


@pytest.mark.parametrize("isolation", ["AUTOCOMMIT", "SERIALIZABLE"])
def test_pg8000_lost_connections_leave_the_pool_whole(
    pg8000_engine: sa.Engine, isolation: str
) -> None:
    """Resetting the isolation level must not fail, or the connection never leaves the pool's count."""
    for _ in range(2):
        with pg8000_engine.connect() as c:
            c.execution_options(isolation_level=isolation)
            assert c.execute(sa.text("SELECT 1")).scalar() == 1
            c.commit()
            _lose(c.connection.dbapi_connection)
        assert cast(sa.QueuePool, pg8000_engine.pool).checkedout() == 0


def test_pg8000_lost_connections_are_closed_quietly(
    pg8000_engine: sa.Engine,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """pg8000 raises on closing one, which SQLAlchemy would log with a traceback, and leaves
    unsent data behind, which Python would complain of on collecting it."""
    gc.collect()
    unraisable: List[Any] = []
    monkeypatch.setattr(sys, "unraisablehook", unraisable.append)
    # Several, as the latest to be lost may not be collected yet.
    for _ in range(4):
        with pg8000_engine.connect() as c:
            assert c.execute(sa.text("SELECT 1")).scalar() == 1
            dbapi_conn = c.connection.dbapi_connection
        _lose(dbapi_conn)
        del dbapi_conn
        gc.collect()
    assert unraisable == []
    assert [r for r in caplog.records if r.name.startswith("sqlalchemy.pool")] == []


def test_pg8000_server_errors_are_not_disconnects(pg8000_engine: sa.Engine) -> None:
    """Whatever they quote, or they would be retried forever."""
    quoting = "DO $$ BEGIN RAISE 'the connection is closed, network error'; END $$"
    with pg8000_engine.connect() as c:
        pid = c.execute(sa.text("SELECT pg_backend_pid()")).scalar()
        with pytest.raises(DBAPIError, match="connection is closed") as raised:
            c.exec_driver_sql(quoting)
        assert not raised.value.connection_invalidated
        assert not retriable_postgres_exception(raised.value)
    # The connection is kept.
    with pg8000_engine.connect() as c:
        assert c.execute(sa.text("SELECT pg_backend_pid()")).scalar() == pid


def test_pg8000_reports_why_the_server_ended_a_session(
    pg8000_engine: sa.Engine,
) -> None:
    killer = create_postgres_engine(_pg8000_url(), isolation_level="AUTOCOMMIT")
    with killer.connect() as k, pg8000_engine.connect() as c:
        pid = {"pid": c.execute(sa.text("SELECT pg_backend_pid()")).scalar()}
        k.execute(sa.text("SELECT pg_terminate_backend(:pid)"), pid)

        def ended() -> None:
            query = sa.text("SELECT count(*) FROM pg_stat_activity WHERE pid = :pid")
            assert k.execute(query, pid).scalar() == 0

        retry_until_success(ended, interval=0.1)
        with pytest.raises(DBAPIError, match="administrator command") as raised:
            c.execute(sa.text("SELECT 1"))
        assert retriable_postgres_exception(raised.value)
    killer.dispose()


def test_pg8000_isolation_levels(pg8000_engine: sa.Engine) -> None:
    def level(c: sa.Connection) -> Any:
        return c.execute(sa.text("SHOW transaction_isolation")).scalar()

    for isolation in ("SERIALIZABLE", "REPEATABLE READ", "READ COMMITTED"):
        with pg8000_engine.connect() as c:
            c.execution_options(isolation_level=isolation)
            # Every transaction of the checkout, not just the first.
            for _ in range(2):
                assert level(c) == isolation.lower()
                c.commit()
        # The next checkout of this, the only connection, is back to the default.
        with pg8000_engine.connect() as c:
            assert level(c) == "read committed"

    serializable = create_postgres_engine(
        _pg8000_url(), isolation_level="SERIALIZABLE", pool_size=1, max_overflow=0
    )
    with serializable.connect() as c:
        c.execution_options(isolation_level="READ COMMITTED")
        assert level(c) == "read committed"
    with serializable.connect() as c:
        c.execution_options(isolation_level="AUTOCOMMIT")
        assert c.execute(sa.text("SELECT 1")).scalar() == 1
    with serializable.connect() as c:
        assert level(c) == "serializable"
    serializable.dispose()


def test_pg8000_isolation_levels_where_begun_elsewhere(
    pg8000_engine: sa.Engine,
) -> None:
    """SQLAlchemy's own begin comes after a begin listener's queries, and not at all in a
    two-phase transaction."""
    query = sa.text("SHOW transaction_isolation")
    with pg8000_engine.connect() as c:
        c.execution_options(isolation_level="SERIALIZABLE")
        transaction = c.begin_twophase()
        assert c.execute(query).scalar() == "serializable"
        transaction.rollback()

    def begin(c: sa.Connection) -> None:
        c.exec_driver_sql("SELECT set_config('dbos.test', 'x', true)")

    sa_event.listen(pg8000_engine, "begin", begin)
    for isolation in ("SERIALIZABLE", "REPEATABLE READ", "READ COMMITTED"):
        with pg8000_engine.connect() as c:
            c.execution_options(isolation_level=isolation)
            for _ in range(2):
                assert c.execute(query).scalar() == isolation.lower()
                c.commit()
        with pg8000_engine.connect() as c:
            assert c.execute(query).scalar() == "read committed"


def test_pg8000_datasource_replaces_lost_connections(
    skip_with_sqlite: None, skip_with_sharding: None, migrated_system_database: None
) -> None:
    """Outside a workflow, setting the isolation level is the first use of a connection."""
    schema = f"ds_test_{uuid.uuid4().hex[:8]}"
    url = _pg8000_url().render_as_string(hide_password=False)
    ds = SQLAlchemyDatasource.create(url, schema=schema)

    @ds.transaction()
    def level() -> Any:
        return ds.sql_session().execute(sa.text("SHOW transaction_isolation")).scalar()

    try:
        assert level() == "serializable"
        pooled = ds.engine.raw_connection()
        dbapi_conn = pooled.dbapi_connection
        pooled.close()
        _lose(dbapi_conn)
        assert level() == "serializable"
    finally:
        with ds.engine.begin() as c:
            c.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        ds.engine.dispose()


def _assert_waiting(sys_db: PostgresSystemDatabase, workflow_id: str) -> None:
    """Assert the workflow is waiting for a message, so only a notification wakes it."""
    assert any(
        payload.startswith(workflow_id)
        for payload, _, _ in sys_db.notifications_map.snapshot()
    )


@contextmanager
def _switching_pooler(url: sa.URL) -> Iterator[sa.URL]:
    """A URL for one connection through a transaction pooler, which changes between two
    sessions whenever neither is in a transaction."""
    server = socket.create_server(("127.0.0.1", 0))
    host = url.host or "localhost"
    # A second session, already logged in. The client's own login makes the first.
    other = pg8000.connect(
        url.username,
        host=host,
        port=url.port or 5432,
        password=url.password,
        database=url.database,
        ssl_context=False,
    )

    def serve() -> None:
        try:
            client, _ = server.accept()
        except OSError:
            return
        current = socket.create_connection((host, url.port or 5432))
        idle_session = cast(socket.socket, other._usock)
        unread = b""
        with client, current:
            try:
                while True:
                    ready = select.select([client, current], [], [])[0]
                    if client in ready:
                        data = client.recv(65536)
                        if not data:
                            return
                        current.sendall(data)
                        continue
                    data = current.recv(65536)
                    if not data:
                        return
                    client.sendall(data)
                    unread += data
                    last = b""
                    # Each message is a one-byte type, then a length that counts itself.
                    while len(unread) >= 5:
                        size = 1 + int.from_bytes(unread[1:5], "big")
                        if len(unread) < size:
                            break
                        last, unread = unread[:size], unread[size:]
                    # Ready for a query, outside any transaction.
                    if not unread and last[:1] == b"Z" and last[5:] == b"I":
                        current, idle_session = idle_session, current
            except OSError:
                return

    threading.Thread(target=serve, daemon=True).start()
    try:
        yield url.set(host="127.0.0.1", port=server.getsockname()[1])
    finally:
        server.close()
        other.close()


def test_pg8000_autocommit_through_a_transaction_pooler(
    pg8000_engine: sa.Engine,
) -> None:
    """Each statement must reach the server whole, as the next message may not reach the
    same session."""
    with _switching_pooler(pg8000_engine.url) as url:
        engine = create_postgres_engine(
            url, pool_size=1, max_overflow=0, connect_args={"ssl_context": False}
        )
        query = sa.text("SELECT CAST(:i AS INT), pg_backend_pid()")
        with engine.connect() as c:
            c.execution_options(isolation_level="AUTOCOMMIT")
            rows = [c.execute(query, {"i": i}).one() for i in range(6)]
            assert [row[0] for row in rows] == list(range(6))
            # The sessions did change.
            assert len({row[1] for row in rows}) == 2
        engine.dispose()


class _Word(str, Enum):
    NULL = "null"
    WORD = "word"


def test_pg8000_arrays(pg8000_engine: sa.Engine) -> None:
    """pg8000 leaves a "null" string unquoted unless it is in capitals, making it NULL."""
    array = ["null", "Null", "NULL", None, "", "a b", "a,b", 'a"b', "a\\b", "{}", "é"]
    with pg8000_engine.connect() as c:
        unnested = sa.func.unnest(sa.literal(array, sa.ARRAY(sa.Text)))
        assert list(c.execute(sa.select(unnested)).scalars()) == array
        unnested = sa.func.unnest(sa.literal(list(_Word), sa.ARRAY(sa.Text)))
        assert list(c.execute(sa.select(unnested)).scalars()) == ["null", "word"]
        for type_, value in (
            (sa.ARRAY(sa.Text, dimensions=2), [["null", "a"], ["b", "c"]]),
            (sa.ARRAY(sa.Integer), [1, None, 2]),
        ):
            assert c.execute(sa.select(sa.literal(value, type_))).scalar() == value


def test_pg8000_any_connection_takes_notifications(pg8000_engine: sa.Engine) -> None:
    """A transaction pooler may hand the listener's to any connection, and not all in ASCII."""
    with pg8000_engine.connect() as c:
        c.execute(sa.text("LISTEN pg_driver_test"))
        c.commit()
        for i in range(3):
            query = sa.text(
                "SELECT pg_notify('pg_driver_test', 'café'), CAST(:i AS INT)"
            )
            assert c.execute(query, {"i": i}).one()[1] == i
            c.commit()


def test_pg8000_closing_a_listener_ends_its_wait(pg8000_engine: sa.Engine) -> None:
    """Otherwise shutdown waits for the listener thread, which an unreachable server never wakes."""
    conn = pg8000_engine.raw_connection()
    conn.detach()
    dbapi_conn = cast(Any, conn.dbapi_connection)
    listen("pg8000", dbapi_conn, ["pg_driver_test"])
    cursor = dbapi_conn.cursor()
    cursor.execute("SELECT pg_backend_pid()")
    pid = {"pid": cursor.fetchone()[0]}

    def wait() -> None:
        try:
            cursor.execute("SELECT pg_sleep(60)")
        except Exception:
            pass

    waiter = threading.Thread(target=wait, daemon=True)
    waiter.start()
    try:

        def waiting() -> None:
            query = sa.text("SELECT wait_event FROM pg_stat_activity WHERE pid = :pid")
            with pg8000_engine.connect() as c:
                assert c.execute(query, pid).scalar() == "PgSleep"

        retry_until_success(waiting, interval=0.1)
        close_listener("pg8000", dbapi_conn)
        waiter.join(timeout=5)
        assert not waiter.is_alive()
    finally:
        with pg8000_engine.begin() as c:
            c.execute(sa.text("SELECT pg_terminate_backend(:pid)"), pid)


def test_pg8000_listener_receives_bursts(pg8000_engine: sa.Engine) -> None:
    """More notifications than pg8000 keeps by default arrive in one read, and not all in
    the ASCII it expects."""
    conn = pg8000_engine.raw_connection()
    conn.detach()
    dbapi_conn = conn.dbapi_connection
    assert dbapi_conn is not None
    try:
        listen("pg8000", dbapi_conn, ["pg_driver_test"])
        with pg8000_engine.begin() as c:
            c.execute(
                sa.text(
                    "SELECT pg_notify('pg_driver_test', 'café-' || i) "
                    "FROM generate_series(1, 500) AS i"
                )
            )
        received: List[Any] = []
        deadline = time.monotonic() + 10
        while len(received) < 500 and time.monotonic() < deadline:
            received.extend(notifications("pg8000", dbapi_conn))
        assert received == [("pg_driver_test", f"café-{i}") for i in range(1, 501)]
    finally:
        conn.close()

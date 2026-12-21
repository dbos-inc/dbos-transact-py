"""Startup logs, migration errors, and reset errors must not print query-string secrets.

SQLAlchemy's render_as_string(hide_password=True) masks only the userinfo
password. libpq also accepts password and sslpassword as query parameters.
"""

import logging
from pathlib import Path
from typing import Any, cast

import pytest
import sqlalchemy as sa
from click.testing import CliRunner

from dbos._error import DBOSInitializationError
from dbos._logger import dbos_logger
from dbos._sys_db import SystemDatabase
from dbos._utils import GlobalParams

_URL = (
    "postgresql://appuser:usersecret@db.example:5432/app"
    "?sslmode=require&password=querysecret&sslpassword=keysecret"
)
_REDACTED = (
    "postgresql://appuser:***@db.example:5432/app"
    "?password=***&sslmode=require&sslpassword=***"
)


def _capture_dbos_logs() -> tuple[list[str], logging.Handler]:
    messages: list[str] = []

    class _Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            messages.append(record.getMessage())

    return messages, _Capture()


def test_render_db_url_masks_query_secrets() -> None:
    from dbos._utils import render_db_url

    assert render_db_url(_URL) == _REDACTED
    assert "usersecret" not in render_db_url(_URL)
    assert "querysecret" not in render_db_url(_URL)
    assert "keysecret" not in render_db_url(_URL)

    parsed = sa.make_url("postgresql://u@host/db?password=s3cret&sslmode=disable")
    assert (
        render_db_url(parsed) == "postgresql://u@host/db?password=***&sslmode=disable"
    )
    # The engine URL is still used to connect; redaction must not rewrite it.
    assert parsed.query["password"] == "s3cret"

    assert (
        render_db_url("postgresql://u@host/db?Password=s3cret&SSLPassword=k3y")
        == "postgresql://u@host/db?Password=***&SSLPassword=***"
    )
    # An encoded key is decoded by SQLAlchemy before it is rendered.
    assert render_db_url("postgresql://u@host/db?pass%77ord=s3cret") == (
        "postgresql://u@host/db?password=***"
    )
    special = render_db_url("postgresql://u@host/db?password=a%26b%3Dc&sslmode=require")
    assert "a%26b" not in special
    assert "password=***" in special
    assert "sslmode=require" in special

    repeated = render_db_url(
        "postgresql://u@host/db?password=one&password=two&sslmode=disable"
    )
    assert "one" not in repeated and "two" not in repeated
    assert repeated.count("password=***") == 2

    plain = "postgresql://u@host/db?connect_timeout=10&sslmode=require"
    assert render_db_url(plain) == sa.make_url(plain).render_as_string(
        hide_password=True
    )
    assert render_db_url("sqlite:///tmp/app.sqlite") == "sqlite:///tmp/app.sqlite"


def test_datasource_init_log_hides_query_secrets() -> None:
    from dbos._datasource import _log_datasource_init

    messages, handler = _capture_dbos_logs()
    previous = dbos_logger.level
    dbos_logger.setLevel(logging.INFO)
    dbos_logger.addHandler(handler)
    try:
        _log_datasource_init("datasource", _URL, {"pool_size": 2}, has_engine=False)
    finally:
        dbos_logger.removeHandler(handler)
        dbos_logger.setLevel(previous)

    text = "\n".join(messages)
    assert "usersecret" not in text
    assert "querysecret" not in text
    assert "keysecret" not in text
    assert _REDACTED in text
    assert "pool_size" in text


def test_system_migration_error_hides_query_secrets() -> None:
    class _Engine:
        url = sa.make_url(_URL)

    class _Database:
        engine = _Engine()

    with pytest.raises(DBOSInitializationError) as raised:
        SystemDatabase._assert_migration_version(cast(Any, _Database()), 1, 3)

    text = str(raised.value)
    assert "usersecret" not in text
    assert "querysecret" not in text
    assert "keysecret" not in text
    assert _REDACTED in text


def test_datasource_migration_error_hides_query_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dbos import _datasource_migration as migration

    def _behind(_conn: Any, _schema: Any) -> tuple[int, int]:
        return (0, 1)

    monkeypatch.setattr(migration, "get_datasource_migration_versions", _behind)
    with pytest.raises(DBOSInitializationError) as raised:
        migration.verify_datasource_migrations(
            cast(Any, object()), "dbos", sa.make_url(_URL)
        )

    text = str(raised.value)
    assert "querysecret" not in text
    assert "keysecret" not in text
    assert "usersecret" not in text
    assert _REDACTED in text


def test_migrate_echo_hides_query_secrets(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from dbos.cli import cli as cli_mod

    def _skip_migrations(**_kwargs: Any) -> None:
        return None

    def _noop() -> None:
        return None

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(GlobalParams, "dbos_cloud", False)
    monkeypatch.setattr(cli_mod, "init_logger", _noop)
    monkeypatch.setattr(cli_mod, "run_dbos_database_migrations", _skip_migrations)
    result = CliRunner().invoke(cli_mod.app, ["migrate", "--sys-db-url", _URL])

    assert result.exit_code == 0, result.output
    assert "usersecret" not in result.output
    assert "querysecret" not in result.output
    assert "keysecret" not in result.output
    assert _REDACTED in result.output


def test_migrate_grant_log_hides_query_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """DBOS.migrate logs the URL when granting an application role. No database."""
    from contextlib import contextmanager

    from dbos import _dbos as dbos_mod
    from dbos._dbos import DBOS

    class _SysDb:
        def run_migrations(self, *, fail_on_lock_timeout: bool = False) -> None:
            return None

        def destroy(self) -> None:
            return None

    def _create(*_args: Any, **_kwargs: Any) -> _SysDb:
        return _SysDb()

    connected: list[str] = []

    class _Exec:
        def execute(self, *_args: Any, **_kwargs: Any) -> None:
            return None

    @contextmanager
    def _connection() -> Any:
        yield _Exec()

    class _Begun:
        def execution_options(self, **_kwargs: Any) -> Any:
            return _connection()

    class _Engine:
        def connect(self) -> _Begun:
            return _Begun()

        def dispose(self) -> None:
            return None

    def _engine(url: Any, **_kwargs: Any) -> _Engine:
        connected.append(url.render_as_string(hide_password=False))
        return _Engine()

    monkeypatch.setattr(SystemDatabase, "create", _create)
    monkeypatch.setattr(dbos_mod, "create_postgres_engine", _engine)

    messages, handler = _capture_dbos_logs()
    previous = dbos_logger.level
    dbos_logger.setLevel(logging.INFO)
    dbos_logger.addHandler(handler)
    try:
        DBOS.migrate(_URL, application_role="app_role")
    finally:
        dbos_logger.removeHandler(handler)
        dbos_logger.setLevel(previous)

    text = "\n".join(messages)
    assert "Granting permissions" in text
    assert "usersecret" not in text
    assert "querysecret" not in text
    assert "keysecret" not in text
    assert "password=***" in text
    assert "sslpassword=***" in text
    # The engine still receives the real URL; only the log is redacted.
    assert connected
    assert "usersecret" in connected[0]
    assert "querysecret" in connected[0]
    assert "keysecret" in connected[0]


_NAMELESS_POSTGRES = (
    "postgresql://appuser:usersecret@db.example:5432"
    "?password=querysecret&sslpassword=keysecret"
)
_NAMELESS_SQLITE = (
    "sqlite://appuser:usersecret@?password=querysecret&sslpassword=keysecret"
)


def test_postgres_reset_error_hides_query_secrets() -> None:
    from dbos._sys_db_postgres import PostgresSystemDatabase

    with pytest.raises(ValueError) as raised:
        PostgresSystemDatabase._reset_system_database(_NAMELESS_POSTGRES)

    text = str(raised.value)
    assert "usersecret" not in text
    assert "querysecret" not in text
    assert "keysecret" not in text
    assert "password=***" in text
    assert "sslpassword=***" in text


def test_sqlite_reset_error_hides_query_secrets() -> None:
    from dbos._sys_db_sqlite import SQLiteSystemDatabase

    with pytest.raises(ValueError) as raised:
        SQLiteSystemDatabase._reset_system_database(_NAMELESS_SQLITE)

    text = str(raised.value)
    assert "usersecret" not in text
    assert "querysecret" not in text
    assert "keysecret" not in text
    assert "password=***" in text
    assert "sslpassword=***" in text

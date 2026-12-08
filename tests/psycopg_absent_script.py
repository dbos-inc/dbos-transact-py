"""Run workflows on SQLite with psycopg unimportable.

A user may exclude psycopg from their install, so importing dbos must never need it. Run as
a subprocess by tests/test_pg_driver.py::test_dbos_runs_without_psycopg: the blocker has to
be installed before dbos is imported.

Usage: python psycopg_absent_script.py <sqlite_path>
"""

import sys
from typing import Any, Optional, Sequence


class _BlockPsycopg:
    """Meta path finder that makes any psycopg import fail, as if it were not installed."""

    def find_spec(
        self, name: str, path: Optional[Sequence[str]] = None, target: Any = None
    ) -> None:
        if name.split(".")[0] in ("psycopg", "psycopg_binary"):
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return None


def main() -> None:
    sqlite_path = sys.argv[1]
    sys.meta_path.insert(0, _BlockPsycopg())

    # Imported here, not at module scope: the blocker must be in place first.
    import dbos.cli.cli
    from dbos import DBOS, DBOSClient, SQLAlchemyDatasource
    from dbos._error import DBOSInitializationError

    DBOS(
        config={"name": "no-psycopg", "system_database_url": f"sqlite:///{sqlite_path}"}
    )

    @DBOS.step()
    def a_step() -> str:
        return "stepped"

    @DBOS.workflow()
    def a_workflow() -> str:
        return a_step()

    DBOS.launch()
    assert a_workflow() == "stepped"
    DBOS.destroy(destroy_registry=True)

    # A URL that needs psycopg says what to do about it.
    url = "postgresql://postgres:dbos@localhost:1/none"
    for connect in (
        lambda: DBOSClient(system_database_url=url, lazy=True),
        lambda: SQLAlchemyDatasource.create(url),
    ):
        try:
            connect()
        except DBOSInitializationError as e:
            assert "dbos[pg8000]" in str(e)
        else:
            raise AssertionError("Connected without psycopg")

    print("OK")


if __name__ == "__main__":
    main()

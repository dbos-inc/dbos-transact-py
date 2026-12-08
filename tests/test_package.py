import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest
import requests
import sqlalchemy as sa
import yaml

from dbos._dbos_config import DBOSConfig
from tests.conftest import retry_until_success, using_sharding, using_sqlite

pytestmark = pytest.mark.skipif(
    using_sharding(),
    reason="Runs the CLI against unsharded databases it creates and resets itself",
)


def serve_on_free_port(app_dir: str) -> int:
    """Move a generated app off the templates' fixed port 8000, so concurrent xdist workers' apps do not collide."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = int(s.getsockname()[1])
    root = Path(app_dir)
    mains = [
        path
        for path in (*root.glob("main.py"), *root.glob("*/main.py"))
        if "port=8000" in path.read_text()
    ]
    assert len(mains) == 1, f"expected one main.py serving on port 8000, got {mains}"
    mains[0].write_text(mains[0].read_text().replace("port=8000", f"port={port}"))
    return port


@pytest.mark.timeout(600)
def test_package(
    build_wheel: str,
    db_engine: sa.Engine,
    skip_with_sqlite: None,
    # It runs on the wheel's own dependencies, which include only psycopg.
    skip_with_pg8000: None,
) -> None:

    # Clean up the database from previous runs
    for template_name in ["dbos-db-starter", "dbos-app-starter"]:
        db_starter = template_name == "dbos-db-starter"
        app_db_name = template_name.replace("-", "_")
        sys_db_name = f"{app_db_name}_dbos_sys"
        with db_engine.connect() as connection:
            connection.execution_options(isolation_level="AUTOCOMMIT")
            connection.execute(sa.text(f"DROP DATABASE IF EXISTS {app_db_name}"))
            connection.execute(sa.text(f"DROP DATABASE IF EXISTS {sys_db_name}"))

        with tempfile.TemporaryDirectory() as temp_path:
            temp_path = tempfile.mkdtemp(prefix="dbos-")
            wheel_path = os.path.abspath(build_wheel)

            # Create a new virtual environment in the temp directory
            venv_path = os.path.join(temp_path, ".venv")
            if os.path.exists(venv_path):
                shutil.rmtree(venv_path)

            # To create a venv, we need the system Python executable. TODO: Don't hardcode the path.
            subprocess.check_call(
                [os.path.join("/", "usr", "bin", "python3"), "-m", "venv", venv_path]
            )

            venv = os.environ.copy()
            venv["PATH"] = f"{os.path.join(venv_path, 'bin')}:{venv['PATH']}"
            venv["VIRTUAL_ENV"] = venv_path
            venv["DBOS_DATABASE_URL"] = db_engine.url.set(
                database=app_db_name
            ).render_as_string(hide_password=False)
            venv["DBOS_SYSTEM_DATABASE_URL"] = db_engine.url.set(
                database=sys_db_name
            ).render_as_string(hide_password=False)

            # Install the dbos package into the virtual environment
            subprocess.check_call(
                ["pip", "install", wheel_path], cwd=temp_path, env=venv
            )

            # Next, verify a simple DBOS-only script runs
            subprocess.check_call(["python3", "tests/script_dbos_only.py"], env=venv)

            # Install FastAPI into the virtual environment; FastAPI 0.165.1 fails every request under OpenTelemetry 1.46.
            subprocess.check_call(
                ["pip", "install", "fastapi[standard]", "opentelemetry-api<1.46"],
                cwd=temp_path,
                env=venv,
            )

            # initalize the app with dbos scaffolding
            def init_app() -> None:
                # dbos-app-starter downloads from the GitHub API, and init prints a failed download instead of exiting nonzero, so retry until the download completes.
                result = subprocess.run(
                    ["dbos", "init", template_name, "--template", template_name],
                    cwd=temp_path,
                    capture_output=True,
                    text=True,
                )
                output = f"{result.stdout}{result.stderr}"
                root = Path(temp_path)
                assert any(root.glob("main.py")) or any(
                    root.glob("*/main.py")
                ), f"dbos init produced no main.py:\n{output}"
                if not db_starter:
                    # Printed only once every file is written, so a download that failed partway is retried too.
                    assert "Downloaded" in result.stdout, f"dbos init failed:\n{output}"

            retry_until_success(init_app)
            port = serve_on_free_port(temp_path)

            # Run schema migration
            subprocess.check_call(["dbos", "migrate"], cwd=temp_path, env=venv)

            # Launch the application in the virtual environment as a background process
            process = subprocess.Popen(["dbos", "start"], cwd=temp_path, env=venv)

            try:
                url = f"http://localhost:{port}"
                if db_starter:
                    url += "/greeting/dbos"
                max_retries = 10
                for attempt in range(max_retries):
                    try:
                        with urllib.request.urlopen(url, timeout=1) as response:
                            status_code = response.getcode()
                            assert status_code == 200
                            if db_starter:
                                response_data = response.read().decode("utf-8")
                                data = json.loads(response_data)
                                assert (
                                    data
                                    == "Greetings, dbos! You have been greeted 1 times."
                                )
                            break
                    except (urllib.error.URLError, AssertionError) as e:
                        if attempt < max_retries - 1:  # If not the last attempt
                            print(
                                f"Attempt {attempt + 1} failed: {e}. Retrying in 1 second..."
                            )
                            time.sleep(1)
                        else:
                            print(f"All {max_retries} attempts failed. Last error: {e}")
                            raise
            finally:
                os.kill(process.pid, signal.SIGINT)
                process.wait()


def test_init_config(skip_with_sqlite: None) -> None:
    app_name = "example-name"
    expected_yaml = {
        "name": app_name,
        "language": "python",
        "runtimeConfig": {"start": ["python3 main.py"]},
        "system_database_url": "${DBOS_SYSTEM_DATABASE_URL}",
    }
    with tempfile.TemporaryDirectory() as temp_path:

        subprocess.check_call(
            ["dbos", "init", app_name, "--config"],
            cwd=temp_path,
        )

        config_path = os.path.join(temp_path, "dbos-config.yaml")
        assert os.path.exists(config_path)

        with open(config_path) as f:
            actual_yaml = yaml.safe_load(f)

        assert actual_yaml == expected_yaml


@pytest.mark.parametrize("set_system_url", [False, True])
def test_db_starter_migrate_and_app_agree_on_system_database(
    monkeypatch: pytest.MonkeyPatch, set_system_url: bool
) -> None:
    """`dbos migrate` reads dbos-config.yaml while the running app builds its own
    DBOSConfig, so the two must resolve the same system database whether or not
    DBOS_SYSTEM_DATABASE_URL is set. They diverged once: migrate fell back to
    SQLite while the app used a hardcoded localhost Postgres URL."""
    from dbos._dbos_config import process_config, translate_dbos_config_to_config_file
    from dbos.cli._template_init import copy_template, get_templates_directory
    from dbos.cli.cli import _resolve_db_url

    monkeypatch.setenv(
        "DBOS_DATABASE_URL", "postgresql+psycopg://u:pw@db.example.com:5432/myapp"
    )
    system_url = "postgresql+psycopg://u:pw@db.example.com:5432/myapp_dbos_sys"
    if set_system_url:
        monkeypatch.setenv("DBOS_SYSTEM_DATABASE_URL", system_url)
    else:
        monkeypatch.delenv("DBOS_SYSTEM_DATABASE_URL", raising=False)

    with tempfile.TemporaryDirectory() as temp_path:
        monkeypatch.chdir(temp_path)
        copy_template(
            os.path.join(get_templates_directory(), "dbos-db-starter"),
            "myapp",
            config_mode=False,
        )
        migrate_target = _resolve_db_url(system_database_url=None)

    app_target = process_config(
        data=translate_dbos_config_to_config_file(
            {
                "name": "myapp",
                "system_database_url": os.environ.get("DBOS_SYSTEM_DATABASE_URL"),
            }
        )
    )["system_database_url"]

    assert migrate_target == app_target
    if set_system_url:
        assert migrate_target == system_url


def test_migrate_rejects_bad_config_before_touching_the_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A config this build rejects must fail before the system database is migrated.
    With --sys-db-url the resolver never reads the config, so the read used to happen
    after migrating: the command exited 1 having left a fully migrated database behind,
    and CI read a successful migration as a failed one."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "dbos-config.yaml").write_text("- not\n- a\n- dictionary\n")

    result = subprocess.run(
        ["dbos", "migrate", "-s", "sqlite:///m.sqlite"],
        capture_output=True,
        text=True,
        cwd=tmp_path,
    )

    assert result.returncode != 0
    assert "must contain a dictionary" in result.stdout + result.stderr
    assert not (tmp_path / "m.sqlite").exists()


def test_reset(db_engine: sa.Engine, skip_with_sqlite: None) -> None:
    app_name = "reset-app"
    db_url = db_engine.url.set(database="reset_app").render_as_string(
        hide_password=False
    )
    sys_db_name = "reset_app_dbos_sys"
    sys_db_url = db_engine.url.set(database=sys_db_name).render_as_string(
        hide_password=False
    )
    with tempfile.TemporaryDirectory() as temp_path:
        env = os.environ.copy()
        env["DBOS_DATABASE_URL"] = db_url
        env["DBOS_SYSTEM_DATABASE_URL"] = sys_db_url
        subprocess.check_call(
            ["dbos", "init", app_name, "--template", "dbos-db-starter"],
            cwd=temp_path,
        )

        # Create a system database and verify it exists
        subprocess.check_call(["dbos", "migrate"], cwd=temp_path, env=env)
        with db_engine.connect() as c:
            c.execution_options(isolation_level="AUTOCOMMIT")
            result = c.execute(
                sa.text(
                    f"SELECT COUNT(*) FROM pg_database WHERE datname = '{sys_db_name}'"
                )
            ).scalar()
            assert result == 1

        # Call reset and verify it's destroyed
        subprocess.check_call(
            ["dbos", "reset", "-y", "--sys-db-url", sys_db_url],
            cwd=temp_path,
        )
        with db_engine.connect() as c:
            c.execution_options(isolation_level="AUTOCOMMIT")
            result = c.execute(
                sa.text(
                    f"SELECT COUNT(*) FROM pg_database WHERE datname = '{sys_db_name}'"
                )
            ).scalar()
            assert result == 0


@pytest.mark.timeout(300)
def test_workflow_commands(config: DBOSConfig) -> None:
    assert config["system_database_url"] is not None
    if using_sqlite():
        db_url = config["system_database_url"]
    else:
        db_url = (
            sa.make_url(config["system_database_url"])
            .set(database="dbos_toolbox")
            .render_as_string(hide_password=False)
        )
    with tempfile.TemporaryDirectory() as temp_path:
        env = os.environ.copy()
        env["DBOS_DATABASE_URL"] = db_url
        env["DBOS_SYSTEM_DATABASE_URL"] = db_url
        subprocess.check_call(
            ["dbos", "init", "--template", "dbos-toolbox"],
            cwd=temp_path,
            env=env,
        )
        port = serve_on_free_port(temp_path)
        subprocess.check_call(
            ["dbos", "reset", "-y", "--sys-db-url", db_url], cwd=temp_path
        )
        subprocess.check_call(
            ["dbos", "migrate", "--sys-db-url", db_url], cwd=temp_path, env=env
        )

        schema = "dbos"
        # Get some workflows enqueued on the toolbox, then kill the toolbox
        process = subprocess.Popen(["python3", "main.py"], cwd=temp_path, env=env)
        try:
            session = requests.Session()

            # Wait for the server to come up by hitting the fast static
            # homepage endpoint.
            def ping_root() -> None:
                session.get(f"http://localhost:{port}/", timeout=2).raise_for_status()

            retry_until_success(ping_root, interval=1, max_attempts=30)

            # Trigger /queue. Its handler enqueues 10 workflows on
            # example-queue and then awaits them; each queued step sleeps
            # 5s, so we use a short read timeout so we kill the server
            # while the enqueued workflows are still PENDING.
            try:
                session.get(f"http://localhost:{port}/queue", timeout=1)
            except requests.exceptions.Timeout:
                pass
            time.sleep(1)  # So the queued workflows can start
        finally:
            # Because the toolbox steps sleep for 5 seconds, all the steps should be PENDING
            os.kill(process.pid, signal.SIGKILL)
            process.wait()

        # Verify the output is valid JSON
        output = subprocess.check_output(
            ["dbos", "workflow", "list", "--sys-db-url", db_url, "--schema", schema],
            cwd=temp_path,
        )
        data = json.loads(output)
        assert isinstance(data, list) and len(data) == 10

        # Only example-queue: a */15 cron tick during the run enqueues one more workflow.
        output = subprocess.check_output(
            [
                "dbos",
                "workflow",
                "queue",
                "list",
                "--queue-name",
                "example-queue",
                "--sys-db-url",
                db_url,
                "--schema",
                schema,
            ],
            cwd=temp_path,
        )
        workflows = json.loads(output)
        assert isinstance(workflows, list) and len(workflows) == 10
        for wf in workflows:
            output = subprocess.check_output(
                [
                    "dbos",
                    "workflow",
                    "get",
                    wf["workflow_id"],
                    "--sys-db-url",
                    db_url,
                    "--schema",
                    schema,
                ],
                cwd=temp_path,
            )
            get_wf_data = json.loads(output)
            assert isinstance(get_wf_data, dict)
            assert get_wf_data["workflow_id"] == wf["workflow_id"]

        # workflow ID is a preffix to each step ID
        wf_id = "-".join(workflows[0]["workflow_id"].split("-")[:-1])
        get_steps_output = subprocess.check_output(
            [
                "dbos",
                "workflow",
                "steps",
                wf_id,
                "--sys-db-url",
                db_url,
                "--schema",
                schema,
            ],
            cwd=temp_path,
        )
        get_steps_data = json.loads(get_steps_output)
        assert isinstance(get_steps_data, list)
        assert len(get_steps_data) == 10

        # From now pass database url in the environment

        # cancel the workflow and check the status is CANCELLED
        subprocess.check_output(
            ["dbos", "workflow", "cancel", wf_id, "--schema", schema],
            cwd=temp_path,
            env=env,
        )
        output = subprocess.check_output(
            ["dbos", "workflow", "get", wf_id, "--schema", schema],
            cwd=temp_path,
            env=env,
        )
        get_wf_data = json.loads(output)
        assert isinstance(get_wf_data, dict)
        assert get_wf_data["status"] == "CANCELLED"

        # resume the workflow and check the status is ENQUEUED
        subprocess.check_output(
            ["dbos", "workflow", "resume", wf_id, "--schema", schema],
            cwd=temp_path,
            env=env,
        )
        output = subprocess.check_output(
            ["dbos", "workflow", "get", wf_id, "--schema", schema],
            cwd=temp_path,
            env=env,
        )
        get_wf_data = json.loads(output)
        assert isinstance(get_wf_data, dict)
        assert get_wf_data["status"] == "ENQUEUED"

        # fork the workflow at step 5 and check it has a new ID and its status is ENQUEUED
        output = subprocess.check_output(
            ["dbos", "workflow", "fork", wf_id, "--step", "5", "--schema", schema],
            cwd=temp_path,
            env=env,
        )
        fork_wf_data = json.loads(output)
        assert isinstance(fork_wf_data, dict)
        assert fork_wf_data["workflow_id"] != wf_id
        assert fork_wf_data["status"] == "ENQUEUED"

        # fork the workflow with custom forked workflow ID
        custom_fork_id = "custom-fork-id-12345"
        output = subprocess.check_output(
            [
                "dbos",
                "workflow",
                "fork",
                wf_id,
                "--step",
                "3",
                "--forked-workflow-id",
                custom_fork_id,
            ],
            cwd=temp_path,
            env=env,
        )
        custom_fork_data = json.loads(output)
        assert isinstance(custom_fork_data, dict)
        assert custom_fork_data["workflow_id"] == custom_fork_id
        assert custom_fork_data["status"] == "ENQUEUED"

        # verify the forked workflow data with get command
        output = subprocess.check_output(
            ["dbos", "workflow", "get", custom_fork_id], cwd=temp_path, env=env
        )
        custom_fork_get_data = json.loads(output)
        assert isinstance(custom_fork_get_data, dict)
        assert custom_fork_get_data["workflow_id"] == custom_fork_id

        # fork the workflow with custom application version
        output = subprocess.check_output(
            [
                "dbos",
                "workflow",
                "fork",
                wf_id,
                "--step",
                "2",
                "--application-version",
                "test-version",
            ],
            cwd=temp_path,
            env=env,
        )
        version_fork_data = json.loads(output)
        assert isinstance(version_fork_data, dict)
        assert version_fork_data["workflow_id"] != wf_id
        assert version_fork_data["status"] == "ENQUEUED"

        # verify the forked workflow data with get command and check application version
        output = subprocess.check_output(
            ["dbos", "workflow", "get", version_fork_data["workflow_id"]],
            cwd=temp_path,
            env=env,
        )
        version_fork_get_data = json.loads(output)
        assert isinstance(version_fork_get_data, dict)
        assert version_fork_get_data["workflow_id"] == version_fork_data["workflow_id"]
        assert version_fork_get_data["app_version"] == "test-version"

        # fork the workflow with both custom ID and application version
        custom_fork_id2 = "custom-fork-with-version-67890"
        output = subprocess.check_output(
            [
                "dbos",
                "workflow",
                "fork",
                wf_id,
                "--step",
                "4",
                "--forked-workflow-id",
                custom_fork_id2,
                "--application-version",
                "v2.0.0",
            ],
            cwd=temp_path,
            env=env,
        )
        combined_fork_data = json.loads(output)
        assert isinstance(combined_fork_data, dict)
        assert combined_fork_data["workflow_id"] == custom_fork_id2
        assert combined_fork_data["status"] == "ENQUEUED"

        # verify the forked workflow data with get command and check both ID and application version
        output = subprocess.check_output(
            ["dbos", "workflow", "get", custom_fork_id2], cwd=temp_path, env=env
        )
        combined_fork_get_data = json.loads(output)
        assert isinstance(combined_fork_get_data, dict)
        assert combined_fork_get_data["workflow_id"] == custom_fork_id2
        assert combined_fork_get_data["app_version"] == "v2.0.0"

import os
import runpy
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

SCRIPT_PATH = (
    Path(__file__).resolve().parent.parent
    / "dbos"
    / "_templates"
    / "dbos-db-starter"
    / "start_postgres_docker.py"
)


def test_start_postgres_docker_success() -> None:
    with (
        patch.dict(os.environ, {"PGPASSWORD": "test-password"}),
        patch("subprocess.run", return_value=subprocess.CompletedProcess(["docker"], 0)) as mock_run,
        patch("time.sleep") as mock_sleep,
    ):
        runpy.run_path(str(SCRIPT_PATH), run_name="__main__")

    assert mock_run.call_count == 2
    mock_sleep.assert_not_called()


def test_start_postgres_docker_launch_failure_exits_nonzero() -> None:
    with (
        patch.dict(os.environ, {"PGPASSWORD": "test-password"}),
        patch(
            "subprocess.run",
            side_effect=subprocess.CalledProcessError(1, ["docker", "run"]),
        ),
        pytest.raises(SystemExit) as exc_info,
    ):
        runpy.run_path(str(SCRIPT_PATH), run_name="__main__")

    assert exc_info.value.code == 1


def test_start_postgres_docker_readiness_timeout_exits_nonzero() -> None:
    def fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        if cmd[:2] == ["docker", "run"]:
            return subprocess.CompletedProcess(cmd, 0)
        raise subprocess.CalledProcessError(1, cmd)

    with (
        patch.dict(os.environ, {"PGPASSWORD": "test-password"}),
        patch("subprocess.run", side_effect=fake_run) as mock_run,
        patch("time.sleep") as mock_sleep,
        pytest.raises(SystemExit) as exc_info,
    ):
        runpy.run_path(str(SCRIPT_PATH), run_name="__main__")

    assert exc_info.value.code == 1
    assert mock_run.call_count == 31
    assert mock_sleep.call_count == 30

import subprocess
import sys
from pathlib import Path

_STARTER = (
    Path(__file__).resolve().parents[1]
    / "dbos/_templates/dbos-db-starter/start_postgres_docker.py"
)

# Run the real script in a child process so assertions cover its exit status.
# Mock Docker and sleeps inside that process; these tests need no container.
_DRIVER = """
import os
import runpy
import subprocess
import sys
from unittest.mock import patch

script, scenario = sys.argv[1:]
probes = 0

def docker_run(command, **kwargs):
    global probes
    if command[:2] == ["docker", "run"]:
        if scenario == "launch-failure":
            raise subprocess.CalledProcessError(125, command)
    elif command[:2] == ["docker", "exec"]:
        probes += 1
        if scenario == "timeout" or (scenario == "retry" and probes < 3):
            raise subprocess.CalledProcessError(1, command)
    else:
        raise AssertionError(command)
    return subprocess.CompletedProcess(command, 0)

with patch.dict(os.environ, {"PGPASSWORD": "test-password"}), patch(
    "subprocess.run", side_effect=docker_run
), patch("time.sleep", return_value=None):
    if scenario == "missing-password":
        os.environ.pop("PGPASSWORD")
    sys.argv = [script]
    try:
        runpy.run_path(script, run_name="__main__")
    finally:
        print(f"Readiness probes: {probes}")
"""


def _run_starter(scenario: str) -> "subprocess.CompletedProcess[str]":
    return subprocess.run(
        [sys.executable, "-c", _DRIVER, str(_STARTER), scenario],
        capture_output=True,
        text=True,
        timeout=10,
    )


def test_starter_exits_nonzero_when_docker_launch_fails() -> None:
    result = _run_starter("launch-failure")
    assert result.returncode == 1, result.stdout + result.stderr
    assert "Error starting PostgreSQL in Docker:" in result.stdout
    assert "Readiness probes: 0" in result.stdout


def test_starter_exits_nonzero_when_readiness_times_out() -> None:
    result = _run_starter("timeout")
    assert result.returncode == 1, result.stdout + result.stderr
    assert "Failed to start PostgreSQL." in result.stdout
    assert "Readiness probes: 30" in result.stdout


def test_starter_exits_zero_when_postgres_is_ready() -> None:
    result = _run_starter("success")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Database started successfully!" in result.stdout
    assert "Readiness probes: 1" in result.stdout


def test_starter_retries_readiness_before_succeeding() -> None:
    result = _run_starter("retry")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Database started successfully!" in result.stdout
    assert "Readiness probes: 3" in result.stdout


def test_starter_exits_nonzero_without_password() -> None:
    result = _run_starter("missing-password")
    assert result.returncode == 1, result.stdout + result.stderr
    assert "Error: PGPASSWORD is not set." in result.stdout
    assert "Readiness probes: 0" in result.stdout

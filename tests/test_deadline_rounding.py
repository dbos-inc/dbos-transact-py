from collections.abc import Iterator
from pathlib import Path

import pytest

from dbos import (
    DBOS,
    DBOSClient,
    Debouncer,
    DebouncerClient,
    SetEnqueueOptions,
    _context,
    _core,
    _debouncer,
    _enqueue_options,
    _sys_db,
)
from dbos._context import DBOSContext, SetWorkflowTimeout, WorkflowStartOptions
from dbos._queue import _INTERNAL_QUEUE_CONSTRUCTION, Queue
from dbos._serialization import DefaultSerializer
from dbos._sys_db import SystemDatabase
from dbos._utils import GlobalParams

T0 = 1_700_000_000
T0_MS = T0 * 1000


class Clock:
    def __init__(self, now: float):
        self.now = now

    def time(self) -> float:
        return self.now


@pytest.fixture
def deadline_db(sqlite_path: Path) -> Iterator[SystemDatabase]:
    db = SystemDatabase.create(
        f"sqlite:///{sqlite_path}",
        engine_kwargs={},
        engine=None,
        schema=None,
        serializer=DefaultSerializer(),
        executor_id="deadline-test",
        use_listen_notify=False,
    )
    db.run_migrations()
    try:
        yield db
    finally:
        db.destroy()


@pytest.mark.parametrize("reschedule", [False, True])
def test_delayed_workflows_cannot_become_runnable_early(
    deadline_db: SystemDatabase, monkeypatch: pytest.MonkeyPatch, reschedule: bool
) -> None:
    clock = Clock(T0)
    monkeypatch.setattr(_enqueue_options, "time", clock)
    monkeypatch.setattr(_sys_db, "time", clock)
    opts: _enqueue_options.EnqueueOptions = {
        "workflow_name": "workflow",
        "queue_name": "queue",
        "delay_seconds": 5 if reschedule else 0.5005,
    }
    wfid, status = _enqueue_options.build_enqueue_status(
        opts, deadline_db.serializer, (), {}
    )
    status["application_name"] = deadline_db.app_name
    _enqueue_options.insert_enqueue_status(deadline_db, status, opts, None)
    if reschedule:
        deadline_db.set_workflow_delay(wfid, delay_seconds=0.5005)

    clock.now = T0 + 0.5003
    deadline_db.transition_delayed_workflows()
    stored = deadline_db.get_workflow_status(wfid)
    assert stored is not None
    assert stored["status"] == "DELAYED"
    assert stored["delay_until_epoch_ms"] == T0_MS + 501

    clock.now = T0 + 0.501
    deadline_db.transition_delayed_workflows()
    stored = deadline_db.get_workflow_status(wfid)
    assert stored is not None and stored["status"] == "ENQUEUED"


def test_enqueue_option_rounds_fractional_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_context, "time", Clock(T0))
    assert SetEnqueueOptions(delay_seconds=0.5005).delay_until_epoch_ms == T0_MS + 501
    assert SetEnqueueOptions(delay_seconds=1.1).delay_until_epoch_ms == T0_MS + 1100


@pytest.mark.parametrize("partitioned", [False, True])
def test_queued_timeout_does_not_use_a_truncated_start_or_duration(
    deadline_db: SystemDatabase, monkeypatch: pytest.MonkeyPatch, partitioned: bool
) -> None:
    clock = Clock(T0 + 0.0009)
    monkeypatch.setattr(_sys_db, "time", clock)
    opts: _enqueue_options.EnqueueOptions = {
        "workflow_name": "workflow",
        "queue_name": "queue",
        "workflow_timeout": 0.0019,
    }
    if partitioned:
        opts["queue_partition_key"] = "partition"
    wfid, status = _enqueue_options.build_enqueue_status(
        opts, deadline_db.serializer, (), {}
    )
    status["application_name"] = deadline_db.app_name
    _enqueue_options.insert_enqueue_status(deadline_db, status, opts, None)
    queue = Queue(
        "queue",
        database_backed_queue=True,
        token=_INTERNAL_QUEUE_CONSTRUCTION,
        partition_concurrency=1 if partitioned else None,
    )
    if partitioned:
        ids = deadline_db.start_queued_partitioned_workflows(
            queue, "deadline-test", GlobalParams.app_version, is_latest_version=True
        )
    else:
        ids, _ = deadline_db.start_queued_workflows(
            queue,
            "deadline-test",
            GlobalParams.app_version,
            None,
            is_latest_version=True,
        )
    assert ids == [wfid]
    clock.now = T0 + 0.0027  # between the old early deadline and the real 2.8 ms
    assert deadline_db.cancel_timed_out_workflows(10) == []
    stored = deadline_db.get_workflow_status(wfid)
    assert stored is not None
    assert stored["workflow_timeout_ms"] == 2
    assert stored["workflow_deadline_epoch_ms"] == T0_MS + 3
    clock.now = T0 + 0.003
    assert deadline_db.cancel_timed_out_workflows(10) == [wfid]


def test_immediate_timeout_preserves_fractional_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_core, "time", Clock(T0 + 0.0009))
    ctx = DBOSContext()
    timeout = SetWorkflowTimeout(0.0019)
    ctx.start_options = WorkflowStartOptions(
        workflow_timeout_ms=timeout.workflow_timeout_ms
    )
    assert _core._get_timeout_deadline(ctx, None) == (2, T0_MS + 3)
    assert SetWorkflowTimeout(1.1).workflow_timeout_ms == 1100


@pytest.mark.parametrize("via_client", [False, True])
def test_debounce_rounds_initial_and_bounced_deadlines(
    dbos: DBOS, client: DBOSClient, monkeypatch: pytest.MonkeyPatch, via_client: bool
) -> None:
    # The real poller may run concurrently; these test-specific rows are all parked
    # in the future relative to the real wall clock, and we do not sleep for them.
    now = 3_000_000_000
    t0_ms = now * 1000
    clock = Clock(now + 0.0002)
    monkeypatch.setattr(_debouncer, "time", clock)
    monkeypatch.setattr(_enqueue_options, "time", clock)

    @DBOS.workflow()
    def workflow() -> None:
        pass

    debouncer = (
        DebouncerClient(
            client,
            {
                "workflow_name": workflow.__qualname__,
                "queue_name": "_dbos_internal_queue",
            },
            debounce_timeout_sec=0.0041,
        )
        if via_client
        else Debouncer.create(workflow, debounce_timeout_sec=0.0041)
    )
    handle = debouncer.debounce("key", 0.0007)
    stored = dbos._sys_db.get_workflow_status(handle.workflow_id)
    assert stored is not None
    assert stored["delay_until_epoch_ms"] == t0_ms + 1
    assert stored["debounce_deadline_epoch_ms"] == t0_ms + 5

    clock.now = now + 0.0012
    bounced = debouncer.debounce("key", 0.0009)
    assert bounced.workflow_id == handle.workflow_id
    stored = dbos._sys_db.get_workflow_status(handle.workflow_id)
    assert stored is not None and stored["delay_until_epoch_ms"] == t0_ms + 3

    capped = debouncer.debounce("key", 1)
    assert capped.workflow_id == handle.workflow_id
    stored = dbos._sys_db.get_workflow_status(handle.workflow_id)
    assert stored is not None and stored["delay_until_epoch_ms"] == t0_ms + 5

    # When the first period exceeds the cap, the absolute deadline and
    # initial delay must be identical, including in the standalone client.
    initially_capped = debouncer.debounce("new-key", 1)
    stored = dbos._sys_db.get_workflow_status(initially_capped.workflow_id)
    assert stored is not None
    assert stored["debounce_deadline_epoch_ms"] == t0_ms + 6
    assert stored["delay_until_epoch_ms"] == stored["debounce_deadline_epoch_ms"]


@pytest.mark.parametrize("partitioned", [False, True])
def test_empty_dequeue_does_not_round_a_deadline(
    deadline_db: SystemDatabase, monkeypatch: pytest.MonkeyPatch, partitioned: bool
) -> None:
    def unexpected_rounding(*args: object, **kwargs: object) -> int:
        pytest.fail("an empty dequeue should not compute workflow deadlines")

    monkeypatch.setattr(
        _sys_db, "ceil_milliseconds", unexpected_rounding, raising=False
    )
    queue = Queue(
        "empty",
        database_backed_queue=True,
        token=_INTERNAL_QUEUE_CONSTRUCTION,
        partition_concurrency=1 if partitioned else None,
    )
    if partitioned:
        assert not deadline_db.start_queued_partitioned_workflows(
            queue, "deadline-test", GlobalParams.app_version, is_latest_version=True
        )
    else:
        assert deadline_db.start_queued_workflows(
            queue,
            "deadline-test",
            GlobalParams.app_version,
            None,
            is_latest_version=True,
        ) == ([], None)

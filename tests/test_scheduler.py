import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any, List, Tuple, cast
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError

from dbos import (
    DBOS,
    ClientScheduleInput,
    DBOSClient,
    DBOSConfig,
    DBOSConfiguredInstance,
    _scheduler,
)
from dbos._error import DBOSException
from dbos._scheduler import _ScheduleEntry, dynamic_scheduler_loop
from dbos._serialization import DBOSPortableJSONSerializer, DefaultSerializer
from dbos._sys_db import SystemDatabase
from dbos._utils import INTERNAL_QUEUE_NAME

from .conftest import (
    reexecute_workflow_by_id,
    retry_until_success,
    using_sharding,
)


def daily_cron_far_from_now() -> str:
    # Daily cron pinned ~12 hours away, so it can't fire mid-test at any wall-clock time.
    t = datetime.now(timezone.utc) + timedelta(hours=12)
    return f"{t.minute} {t.hour} * * *"


def test_schedule_crud(dbos: DBOS) -> None:
    @DBOS.workflow()
    def my_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def other_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    # Create a schedule with context and timezone
    DBOS.create_schedule(
        schedule_name="test-schedule",
        workflow_fn=my_workflow,
        schedule="* * * * *",
        context={"env": "test"},
        cron_timezone="America/New_York",
    )

    # List schedules and verify
    schedules = DBOS.list_schedules()
    assert len(schedules) == 1
    assert schedules[0]["schedule_name"] == "test-schedule"
    assert schedules[0]["workflow_name"] == my_workflow.dbos_function_name  # type: ignore
    assert schedules[0]["schedule"] == "* * * * *"
    assert schedules[0]["context"] == {"env": "test"}
    assert schedules[0]["workflow_class_name"] is None
    assert schedules[0]["cron_timezone"] == "America/New_York"

    # Get schedule by name
    sched = DBOS.get_schedule("test-schedule")
    assert sched is not None
    assert sched["schedule_name"] == "test-schedule"
    assert sched["workflow_name"] == my_workflow.dbos_function_name  # type: ignore
    assert sched["schedule"] == "* * * * *"
    assert sched["schedule_id"] == schedules[0]["schedule_id"]
    assert sched["context"] == {"env": "test"}
    assert sched["workflow_class_name"] is None
    assert sched["cron_timezone"] == "America/New_York"

    # Get nonexistent schedule
    assert DBOS.get_schedule("nonexistent") is None

    # Reject invalid cron expression
    with pytest.raises(DBOSException, match="Invalid cron schedule"):
        DBOS.create_schedule(
            schedule_name="bad-schedule",
            workflow_fn=my_workflow,
            schedule="not a cron",
        )

    # Reject duplicate schedule name
    with pytest.raises(DBOSException, match="already exists"):
        DBOS.create_schedule(
            schedule_name="test-schedule",
            workflow_fn=my_workflow,
            schedule="0 0 * * *",
        )

    # Reject invalid timezone
    with pytest.raises(DBOSException, match="Invalid timezone"):
        DBOS.create_schedule(
            schedule_name="bad-tz",
            workflow_fn=my_workflow,
            schedule="* * * * *",
            cron_timezone="Fake/Zone",
        )

    # --- list_schedules filters ---
    DBOS.create_schedule(
        schedule_name="other-schedule",
        workflow_fn=other_workflow,
        schedule="0 0 * * *",
    )
    DBOS.pause_schedule("other-schedule")

    # Filter by status
    assert len(DBOS.list_schedules(status="ACTIVE")) == 1
    assert DBOS.list_schedules(status="ACTIVE")[0]["schedule_name"] == "test-schedule"
    assert len(DBOS.list_schedules(status="PAUSED")) == 1
    assert len(DBOS.list_schedules(status=["ACTIVE", "PAUSED"])) == 2
    assert len(DBOS.list_schedules(status="NONEXISTENT")) == 0

    # Filter by workflow_name
    assert len(DBOS.list_schedules(workflow_name=my_workflow.dbos_function_name)) == 1  # type: ignore
    assert len(DBOS.list_schedules(workflow_name=other_workflow.dbos_function_name)) == 1  # type: ignore
    assert len(DBOS.list_schedules(workflow_name=[my_workflow.dbos_function_name, other_workflow.dbos_function_name])) == 2  # type: ignore

    # Filter by schedule_name_prefix
    assert len(DBOS.list_schedules(schedule_name_prefix="test-")) == 1
    assert len(DBOS.list_schedules(schedule_name_prefix="other-")) == 1
    assert len(DBOS.list_schedules(schedule_name_prefix=["test-", "other-"])) == 2
    assert len(DBOS.list_schedules(schedule_name_prefix="nonexistent-")) == 0

    # Combine filters
    assert len(DBOS.list_schedules(status="ACTIVE", schedule_name_prefix="test-")) == 1
    assert len(DBOS.list_schedules(status="PAUSED", schedule_name_prefix="test-")) == 0

    # Delete schedules
    DBOS.delete_schedule("other-schedule")
    DBOS.delete_schedule("test-schedule")
    assert DBOS.get_schedule("test-schedule") is None
    assert len(DBOS.list_schedules()) == 0


class _StaleContext:
    """Module-level so it can be pickled into a schedule's context, then removed
    to simulate the application class no longer existing at deserialization time."""

    def __init__(self, region: str) -> None:
        self.region = region


class _FlakyContext:
    """Pickles normally; loading raises while ``broken`` is set, like a context whose class changed."""

    broken = False

    def __init__(self, region: str) -> None:
        self.region = region

    def __reduce__(self) -> Any:
        return (_load_flaky_context, (self.region,))


def _load_flaky_context(region: str) -> _FlakyContext:
    if _FlakyContext.broken:
        raise RuntimeError("context can't be loaded")
    return _FlakyContext(region)


def test_list_schedules_undeserializable_context(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Regression: a schedule's context is serialized application data. If the
    # application code changes so the context can no longer be deserialized (e.g. a
    # class it was pickled against is removed/renamed), listing schedules must not
    # fail for *all* schedules. The bad one comes back as its raw serialized string
    # (and logs a warning); others come through intact.
    @DBOS.workflow()
    def my_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    DBOS.apply_schedules(
        [
            {
                "schedule_name": "good-schedule",
                "workflow_fn": my_workflow,
                "schedule": "* * * * *",
                "context": {"env": "test"},
            },
            {
                "schedule_name": "bad-schedule",
                "workflow_fn": my_workflow,
                "schedule": "* * * * *",
                "context": _StaleContext(region="us"),
            },
        ]
    )

    # The raw serialized form we expect the bad context to fall back to (captured
    # before the class is removed, since we can no longer construct it afterward).
    expected_raw = dbos._sys_db.serializer.serialize(_StaleContext(region="us"))

    # Simulate the application code changing: the class the context was pickled
    # against no longer exists in its module, so pickle.loads can't resolve it.
    monkeypatch.delattr(sys.modules[__name__], "_StaleContext")

    schedules = DBOS.list_schedules()
    assert len(schedules) == 2
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["good-schedule"]["context"] == {"env": "test"}
    # The undeserializable context falls back to its raw serialized string.
    bad_context = by_name["bad-schedule"]["context"]
    assert isinstance(bad_context, str)
    assert bad_context == expected_raw


def test_apply_schedules(dbos: DBOS) -> None:
    @DBOS.workflow()
    def wf_a(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def wf_b(scheduled_at: datetime, ctx: Any) -> None:
        pass

    # Apply two schedules at once (sched-b has automatic_backfill and timezone)
    DBOS.apply_schedules(
        [
            {
                "schedule_name": "sched-a",
                "workflow_fn": wf_a,
                "schedule": "* * * * *",
                "context": {"region": "us"},
            },
            {
                "schedule_name": "sched-b",
                "workflow_fn": wf_b,
                "schedule": "0 0 * * *",
                "context": None,
                "automatic_backfill": True,
                "cron_timezone": "Europe/London",
            },
        ]
    )
    schedules = DBOS.list_schedules()
    assert len(schedules) == 2
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["sched-a"]["schedule"] == "* * * * *"
    assert by_name["sched-a"]["context"] == {"region": "us"}
    assert by_name["sched-a"]["automatic_backfill"] is False
    assert by_name["sched-a"]["cron_timezone"] is None
    assert by_name["sched-b"]["schedule"] == "0 0 * * *"
    assert by_name["sched-b"]["context"] is None
    assert by_name["sched-b"]["automatic_backfill"] is True
    assert by_name["sched-b"]["cron_timezone"] == "Europe/London"

    # Replace sched-a, add sched-c
    DBOS.apply_schedules(
        [
            {
                "schedule_name": "sched-a",
                "workflow_fn": wf_a,
                "schedule": "0 * * * *",
                "context": None,
            },
            {
                "schedule_name": "sched-c",
                "workflow_fn": wf_b,
                "schedule": "*/5 * * * *",
                "context": [1, 2, 3],
            },
        ]
    )
    schedules = DBOS.list_schedules()
    assert len(schedules) == 3
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["sched-a"]["schedule"] == "0 * * * *"
    assert by_name["sched-a"]["context"] is None
    assert by_name["sched-c"]["schedule"] == "*/5 * * * *"
    assert by_name["sched-c"]["context"] == [1, 2, 3]

    # Reject invalid cron
    with pytest.raises(DBOSException, match="Invalid cron schedule"):
        DBOS.apply_schedules(
            [
                {
                    "schedule_name": "bad",
                    "workflow_fn": wf_a,
                    "schedule": "not a cron",
                    "context": None,
                }
            ]
        )

    # Reject missing required fields
    with pytest.raises(DBOSException, match="missing required field 'schedule_name'"):
        DBOS.apply_schedules(
            [{"workflow_fn": wf_a, "schedule": "* * * * *", "context": None}]
        )
    with pytest.raises(DBOSException, match="missing required field 'workflow_fn'"):
        DBOS.apply_schedules(
            [{"schedule_name": "x", "schedule": "* * * * *", "context": None}]
        )
    with pytest.raises(DBOSException, match="missing required field 'schedule'"):
        DBOS.apply_schedules(
            [{"schedule_name": "x", "workflow_fn": wf_a, "context": None}]
        )

    # Reject call from within a workflow
    @DBOS.workflow()
    def bad_workflow() -> None:
        DBOS.apply_schedules(
            [
                {
                    "schedule_name": "x",
                    "workflow_fn": wf_a,
                    "schedule": "* * * * *",
                    "context": None,
                }
            ]
        )

    with pytest.raises(DBOSException, match="cannot be called from within a workflow"):
        DBOS.start_workflow(bad_workflow).get_result()

    # Clean up
    DBOS.delete_schedule("sched-a")
    DBOS.delete_schedule("sched-b")
    DBOS.delete_schedule("sched-c")
    assert len(DBOS.list_schedules()) == 0


def test_apply_schedules_optional_context(dbos: DBOS) -> None:
    # Regression for #747: context is optional in ScheduleInput (total=False), so
    # omitting it must default to None instead of raising KeyError, and the running
    # scheduler must actually fire the workflow with that None context.
    received_contexts: list[Any] = []

    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received_contexts.append(ctx)

    # Note: no "context" key at all.
    DBOS.apply_schedules(
        [
            {
                "schedule_name": "no-context",
                "workflow_fn": scheduled_workflow,
                "schedule": "* * * * * *",
            }
        ]
    )
    schedules = DBOS.list_schedules()
    assert len(schedules) == 1
    assert schedules[0]["schedule_name"] == "no-context"
    assert schedules[0]["context"] is None

    # The scheduler must fire the workflow, passing the defaulted None context.
    def check_fired() -> None:
        assert len(received_contexts) >= 1
        assert all(c is None for c in received_contexts)

    retry_until_success(check_fired)

    DBOS.delete_schedule("no-context")
    assert len(DBOS.list_schedules()) == 0


def test_apply_schedules_concurrent(dbos: DBOS) -> None:
    # Concurrent applies of the same schedule must be idempotent: one row, no error.
    @DBOS.workflow()
    def wf(scheduled_at: datetime, ctx: Any) -> None:
        pass

    num_workers = 8
    # Release all workers at once to maximize the chance of a conflict.
    barrier = threading.Barrier(num_workers)

    def apply_same_schedule() -> None:
        barrier.wait(timeout=30)
        DBOS.apply_schedules(
            [
                {
                    "schedule_name": "shared-schedule",
                    "workflow_fn": wf,
                    "schedule": "* * * * *",
                    "context": {"region": "us"},
                }
            ]
        )

    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(apply_same_schedule) for _ in range(num_workers)]
        # Surface any exception raised by a worker.
        for future in futures:
            future.result()

    # Exactly one schedule should exist, with the expected values.
    schedules = DBOS.list_schedules()
    assert len(schedules) == 1
    assert schedules[0]["schedule_name"] == "shared-schedule"
    assert schedules[0]["schedule"] == "* * * * *"
    assert schedules[0]["context"] == {"region": "us"}
    schedule_id = schedules[0]["schedule_id"]

    # Re-applying leaves one row, updated in place, preserving schedule_id.
    DBOS.apply_schedules(
        [
            {
                "schedule_name": "shared-schedule",
                "workflow_fn": wf,
                "schedule": "0 * * * *",
                "context": {"region": "eu"},
            }
        ]
    )
    schedules = DBOS.list_schedules()
    assert len(schedules) == 1
    assert schedules[0]["schedule_id"] == schedule_id
    assert schedules[0]["schedule"] == "0 * * * *"
    assert schedules[0]["context"] == {"region": "eu"}

    # Clean up
    DBOS.delete_schedule("shared-schedule")
    assert len(DBOS.list_schedules()) == 0


def test_apply_schedules_live_update(dbos: DBOS) -> None:
    # Re-applying a changed schedule must take effect live: the scheduler loop detects the modified definition and re-arms it with the new context, preserving schedule_id.
    received_contexts: list[Any] = []

    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received_contexts.append(ctx)

    DBOS.apply_schedules(
        [
            {
                "schedule_name": "live-update",
                "workflow_fn": scheduled_workflow,
                "schedule": "* * * * * *",
                "context": {"version": 1},
            }
        ]
    )

    def check_fired_v1() -> None:
        assert any(c == {"version": 1} for c in received_contexts)

    retry_until_success(check_fired_v1)

    # Re-apply the same schedule with a new context.
    count_before = len(received_contexts)
    DBOS.apply_schedules(
        [
            {
                "schedule_name": "live-update",
                "workflow_fn": scheduled_workflow,
                "schedule": "* * * * * *",
                "context": {"version": 2},
            }
        ]
    )

    # The running scheduler must pick up the new context and fire it.
    def check_fired_v2() -> None:
        v2 = [c for c in received_contexts[count_before:] if c == {"version": 2}]
        assert len(v2) >= 2

    retry_until_success(check_fired_v2)

    DBOS.delete_schedule("live-update")


def test_apply_schedules_preserves_runtime_state(dbos: DBOS) -> None:
    # A re-apply replaces the definition but must not clobber runtime state (status, last_fired_at).
    @DBOS.workflow()
    def wf(scheduled_at: datetime, ctx: Any) -> None:
        pass

    # Daily cron so it never fires during the test.
    DBOS.apply_schedules(
        [
            {
                "schedule_name": "state-keep",
                "workflow_fn": wf,
                "schedule": "0 0 * * *",
                "context": {"version": 1},
            }
        ]
    )
    DBOS.pause_schedule("state-keep")
    dbos._sys_db.update_last_fired_at("state-keep", "2020-01-01T00:00:00+00:00")

    DBOS.apply_schedules(
        [
            {
                "schedule_name": "state-keep",
                "workflow_fn": wf,
                "schedule": "0 0 * * *",
                "context": {"version": 2},
            }
        ]
    )

    sched = DBOS.get_schedule("state-keep")
    assert sched is not None
    assert sched["status"] == "PAUSED"  # preserved
    assert sched["last_fired_at"] == "2020-01-01T00:00:00+00:00"  # preserved
    assert sched["context"] == {"version": 2}  # definition still updated

    DBOS.delete_schedule("state-keep")


def test_schedule_entry_signature() -> None:
    # Signature must react to definition fields and ignore identity/lifecycle/runtime state.
    from dbos._sys_db import WorkflowSchedule

    base: WorkflowSchedule = {
        "schedule_id": "id-1",
        "schedule_name": "sig",
        "workflow_name": "wf",
        "workflow_class_name": None,
        "schedule": "* * * * *",
        "status": "ACTIVE",
        "context": "ctx",
        "last_fired_at": None,
        "automatic_backfill": False,
        "cron_timezone": None,
        "queue_name": None,
        "application_name": "app-a",
        "shard_key": None,
        "object_name": None,
        "object_id": None,
        "queue_partition_key": None,
    }
    sig = _ScheduleEntry.compute_signature(base)

    # Identity / lifecycle / runtime fields must NOT change the signature.
    for field, value in [
        ("schedule_id", "id-2"),
        ("status", "PAUSED"),
        ("last_fired_at", "2020-01-01T00:00:00+00:00"),
        ("automatic_backfill", True),
        # Ownership, not definition: re-owning a schedule must not re-arm it.
        ("application_name", "app-b"),
    ]:
        assert _ScheduleEntry.compute_signature({**base, field: value}) == sig  # type: ignore[misc]

    # Definition fields MUST change the signature so the loop re-arms the schedule.
    for field, value in [
        ("workflow_name", "wf2"),
        ("workflow_class_name", "SomeClass"),
        ("schedule", "0 * * * *"),
        ("context", "ctx2"),
        ("cron_timezone", "America/Los_Angeles"),
        ("queue_name", "q"),
        ("shard_key", "tenant-a"),
        ("object_name", "Agent"),
        ("object_id", "agent-1"),
        ("queue_partition_key", "agent-1"),
    ]:
        assert _ScheduleEntry.compute_signature({**base, field: value}) != sig  # type: ignore[misc]


def test_schedule_crud_from_workflow(dbos: DBOS) -> None:
    @DBOS.workflow()
    def target_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def crud_workflow() -> None:
        DBOS.create_schedule(
            schedule_name="wf-schedule",
            workflow_fn=target_workflow,
            schedule="* * * * *",
            context={"from": "workflow"},
        )

        schedules = DBOS.list_schedules()
        assert len(schedules) == 1
        assert schedules[0]["schedule_name"] == "wf-schedule"
        assert schedules[0]["context"] == {"from": "workflow"}
        assert schedules[0]["workflow_class_name"] is None

        sched = DBOS.get_schedule("wf-schedule")
        assert sched is not None
        assert sched["schedule_name"] == "wf-schedule"
        assert sched["context"] == {"from": "workflow"}
        assert sched["workflow_class_name"] is None

        DBOS.delete_schedule("wf-schedule")
        assert DBOS.get_schedule("wf-schedule") is None

    handle = DBOS.start_workflow(crud_workflow)
    handle.get_result()

    steps = DBOS.list_workflow_steps(handle.workflow_id)
    step_names = [s["function_name"] for s in steps]
    assert step_names == [
        "DBOS.createSchedule",
        "DBOS.listSchedules",
        "DBOS.getSchedule",
        "DBOS.deleteSchedule",
        "DBOS.getSchedule",
    ]

    forked_handle = DBOS.fork_workflow(handle.workflow_id, len(steps))
    forked_handle.get_result()
    assert [
        s["function_name"] for s in DBOS.list_workflow_steps(forked_handle.workflow_id)
    ] == step_names


def test_dynamic_scheduler_fires(dbos: DBOS) -> None:
    received_a: list[Any] = []
    received_b: list[Any] = []

    @DBOS.workflow()
    def workflow_a(scheduled_at: datetime, ctx: Any) -> None:
        received_a.append(ctx)

    @DBOS.workflow()
    def workflow_b(scheduled_at: datetime, ctx: Any) -> None:
        received_b.append(ctx)

    DBOS.create_schedule(
        schedule_name="every-second-a",
        workflow_fn=workflow_a,
        schedule="* * * * * *",
        context={"id": "a"},
    )
    DBOS.create_schedule(
        schedule_name="every-second-b",
        workflow_fn=workflow_b,
        schedule="* * * * * *",
        context={"id": "b"},
        cron_timezone="America/New_York",
    )

    def check_both_fired_twice() -> None:
        assert len(received_a) >= 2
        assert all(c == {"id": "a"} for c in received_a)
        assert len(received_b) >= 2
        assert all(c == {"id": "b"} for c in received_b)

    retry_until_success(check_both_fired_twice)

    # Verify last_fired_at is set after firing
    sched_a = DBOS.get_schedule("every-second-a")
    sched_b = DBOS.get_schedule("every-second-b")
    assert sched_a is not None
    assert sched_b is not None
    assert sched_a["last_fired_at"] is not None
    assert sched_b["last_fired_at"] is not None
    # last_fired_at should be a valid ISO datetime
    last_fired_a = datetime.fromisoformat(sched_a["last_fired_at"])
    last_fired_b = datetime.fromisoformat(sched_b["last_fired_at"])
    assert last_fired_a <= datetime.now(timezone.utc)
    assert last_fired_b <= datetime.now(timezone.utc)
    # Schedule A has no timezone — last_fired_at should be in UTC
    assert last_fired_a.utcoffset() == timedelta(0)
    # Schedule B uses America/New_York — last_fired_at should carry that offset
    from zoneinfo import ZoneInfo

    ny_tz = ZoneInfo("America/New_York")
    expected_offset = datetime.now(ny_tz).utcoffset()
    assert last_fired_b.utcoffset() == expected_offset

    DBOS.delete_schedule("every-second-a")
    DBOS.delete_schedule("every-second-b")


def test_dynamic_scheduler_delete_stops_firing(dbos: DBOS) -> None:
    wf_counter: int = 0

    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        nonlocal wf_counter
        wf_counter += 1

    DBOS.create_schedule(
        schedule_name="delete-test",
        workflow_fn=scheduled_workflow,
        schedule="* * * * * *",
        context="delete-ctx",
    )

    def check_fired() -> None:
        assert wf_counter >= 1

    retry_until_success(check_fired)

    DBOS.delete_schedule("delete-test")
    # Wait for the main loop to detect the deletion and drop the schedule
    time.sleep(3)
    count_after_delete = wf_counter
    time.sleep(3)
    assert wf_counter == count_after_delete


def test_dynamic_scheduler_add_after_launch(dbos: DBOS) -> None:
    wf_counter: int = 0

    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        nonlocal wf_counter
        wf_counter += 1

    # No schedules yet — wait and confirm nothing fires
    time.sleep(2)
    assert wf_counter == 0

    # Now add a schedule dynamically
    DBOS.create_schedule(
        schedule_name="late-add",
        workflow_fn=scheduled_workflow,
        schedule="* * * * * *",
    )

    def check_fired_twice() -> None:
        assert wf_counter >= 2

    retry_until_success(check_fired_twice)

    DBOS.delete_schedule("late-add")


def test_dynamic_scheduler_replace_schedule(dbos: DBOS) -> None:
    received_contexts: list[Any] = []

    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received_contexts.append(ctx)

    # A daily schedule far from now — must not fire during this test
    DBOS.create_schedule(
        schedule_name="replaceable",
        workflow_fn=scheduled_workflow,
        schedule=daily_cron_far_from_now(),
        context={"version": 1},
    )
    time.sleep(3)
    assert len(received_contexts) == 0

    # Delete it and replace with one that runs every second
    DBOS.delete_schedule("replaceable")
    DBOS.create_schedule(
        schedule_name="replaceable-fast",
        workflow_fn=scheduled_workflow,
        schedule="* * * * * *",
        context={"version": 2},
    )

    def check_fired_v2() -> None:
        assert len(received_contexts) >= 2
        assert all(c == {"version": 2} for c in received_contexts)

    retry_until_success(check_fired_v2)

    # Replace with a new context and verify the workflow picks it up
    count_before = len(received_contexts)
    DBOS.delete_schedule("replaceable-fast")
    DBOS.create_schedule(
        schedule_name="replaceable-fast",
        workflow_fn=scheduled_workflow,
        schedule="* * * * * *",
        context={"version": 3},
    )

    def check_fired_v3() -> None:
        v3 = [c for c in received_contexts[count_before:] if c == {"version": 3}]
        assert len(v3) >= 2

    retry_until_success(check_fired_v3)

    DBOS.delete_schedule("replaceable-fast")


def test_long_schedule_shutdown(dbos: DBOS) -> None:
    wf_counter: int = 0

    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        nonlocal wf_counter
        wf_counter += 1

    # A daily schedule far from now — must not fire during this test
    DBOS.create_schedule(
        schedule_name="replaceable",
        workflow_fn=scheduled_workflow,
        schedule=daily_cron_far_from_now(),
    )
    time.sleep(3)
    assert wf_counter == 0

    # If this test doesn't time out, DBOS can properly shut down
    # despite a very long schedule.


def test_backfill_schedule(dbos: DBOS) -> None:
    received: list[tuple[datetime, Any]] = []

    @DBOS.workflow()
    def backfill_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received.append((scheduled_at, ctx))

    DBOS.create_schedule(
        schedule_name="backfill-test",
        workflow_fn=backfill_workflow,
        schedule="0 * * * *",  # every hour
        context={"env": "backfill"},
    )

    # Backfill from 00:30 to 03:30 — yields 01:00, 02:00, 03:00
    start = datetime(2025, 1, 1, 0, 30, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)
    handles = DBOS.backfill_schedule("backfill-test", start, end)
    assert len(handles) == 3

    # Wait for the enqueued workflows to execute
    for h in handles:
        h.get_result()

    # Filter to the window: the live schedule may also fire if the test crosses a top-of-hour
    backfilled = [(t, c) for t, c in received if start <= t < end]
    expected = [datetime(2025, 1, 1, h, 0, 0, tzinfo=timezone.utc) for h in range(1, 4)]
    assert sorted(t for t, _ in backfilled) == expected
    assert all(ctx == {"env": "backfill"} for _, ctx in backfilled)
    # Backfilled ticks don't move last_fired_at; only a live tick (if the test crosses the hour) can.
    sched = DBOS.get_schedule("backfill-test")
    assert sched is not None
    last = sched["last_fired_at"]
    assert last is None or datetime.fromisoformat(last) >= end

    # Backfilling again should be idempotent (same workflow IDs)
    handles2 = DBOS.backfill_schedule("backfill-test", start, end)
    assert len(handles2) == 3
    time.sleep(1)
    assert len([t for t, _ in received if start <= t < end]) == 3

    # Nonexistent schedule
    with pytest.raises(DBOSException, match="does not exist"):
        DBOS.backfill_schedule("no-such-schedule", start, end)

    DBOS.delete_schedule("backfill-test")


def test_backfill_naive_datetime(dbos: DBOS) -> None:
    """Test timezone-naive datetimes for backfilling — they should be treated as UTC and not throw."""
    received: list[datetime] = []

    @DBOS.workflow()
    def wf(scheduled_at: datetime, ctx: Any) -> None:
        received.append(scheduled_at)

    DBOS.create_schedule(
        schedule_name="backfill-naive",
        workflow_fn=wf,
        schedule="0 * * * *",  # every hour
    )

    # Naive start and end — equivalent to 00:30..03:30 UTC, yields 01:00, 02:00, 03:00
    naive_start = datetime(2025, 1, 1, 0, 30, 0)
    naive_end = datetime(2025, 1, 1, 3, 30, 0)

    handles = DBOS.backfill_schedule("backfill-naive", naive_start, naive_end)
    assert len(handles) == 3
    for h in handles:
        h.get_result()

    # Filter to the window: the live schedule may also fire if the test crosses a top-of-hour
    window_start = naive_start.replace(tzinfo=timezone.utc)
    window_end = naive_end.replace(tzinfo=timezone.utc)
    backfilled = [t for t in received if window_start <= t < window_end]
    expected = [datetime(2025, 1, 1, h, 0, 0, tzinfo=timezone.utc) for h in range(1, 4)]
    assert sorted(backfilled) == expected

    # Mixed (aware start, naive end) should also work
    received.clear()
    aware_start = datetime(2025, 1, 1, 4, 30, 0, tzinfo=timezone.utc)
    naive_end_2 = datetime(2025, 1, 1, 6, 30, 0)
    handles = DBOS.backfill_schedule("backfill-naive", aware_start, naive_end_2)
    assert len(handles) == 2

    DBOS.delete_schedule("backfill-naive")


def test_backfill_with_timezone(dbos: DBOS) -> None:
    received_utc: list[datetime] = []
    received_ny: list[datetime] = []

    @DBOS.workflow()
    def wf_utc(scheduled_at: datetime, ctx: Any) -> None:
        received_utc.append(scheduled_at)

    @DBOS.workflow()
    def wf_ny(scheduled_at: datetime, ctx: Any) -> None:
        received_ny.append(scheduled_at)

    # Same cron (midnight daily), different timezones
    DBOS.create_schedule(
        schedule_name="tz-utc",
        workflow_fn=wf_utc,
        schedule="0 0 * * *",
    )
    DBOS.create_schedule(
        schedule_name="tz-ny",
        workflow_fn=wf_ny,
        schedule="0 0 * * *",
        cron_timezone="America/New_York",
    )

    # Backfill a window that contains two UTC midnights and two NY midnights
    # In winter, America/New_York is UTC-5
    # Start just before midnight UTC Jan 1
    start = datetime(2024, 12, 31, 23, 0, 0, tzinfo=timezone.utc)
    end = datetime(2025, 1, 3, 0, 0, 0, tzinfo=timezone.utc)

    handles_utc = DBOS.backfill_schedule("tz-utc", start, end)
    handles_ny = DBOS.backfill_schedule("tz-ny", start, end)

    for h in handles_utc + handles_ny:
        h.get_result()

    # Filter to the window: the live schedules may also fire if the test crosses their midnight
    # UTC schedule: midnight UTC on Jan 1 and Jan 2
    utc_times = sorted(t for t in received_utc if start <= t < end)
    assert len(utc_times) == 2
    assert utc_times[0].day == 1 and utc_times[0].hour == 0
    assert utc_times[1].day == 2 and utc_times[1].hour == 0

    # NY schedule: midnight Eastern = 05:00 UTC, so Jan 1 05:00 and Jan 2 05:00
    ny_times = sorted(t for t in received_ny if start <= t < end)
    assert len(ny_times) == 2
    for t in ny_times:
        # Midnight in New York
        assert t.hour == 0
        assert t.minute == 0
    # The NY times should be different instants from the UTC times
    # Convert to UTC for comparison: midnight EST = 05:00 UTC
    ny_utc_times = sorted(t.astimezone(timezone.utc) for t in ny_times)
    assert ny_utc_times[0].hour == 5
    assert ny_utc_times[1].hour == 5

    DBOS.delete_schedule("tz-utc")
    DBOS.delete_schedule("tz-ny")


@pytest.mark.parametrize("end_in_utc", [False, True])
@pytest.mark.parametrize(
    "end_minute,end_second,end_fold,expected",
    [
        (
            2,
            0,
            1,
            [
                datetime(2026, 11, 1, 5, 59, tzinfo=timezone.utc),
                datetime(2026, 11, 1, 6, 0, tzinfo=timezone.utc),
                datetime(2026, 11, 1, 6, 1, tzinfo=timezone.utc),
            ],
        ),
        (59, 30, 0, [datetime(2026, 11, 1, 5, 59, tzinfo=timezone.utc)]),
    ],
)
def test_backfill_across_fall_back(
    dbos: DBOS,
    end_in_utc: bool,
    end_minute: int,
    end_second: int,
    end_fold: int,
    expected: list[datetime],
) -> None:
    received: list[datetime] = []

    @DBOS.workflow()
    def backfill_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received.append(scheduled_at.astimezone(timezone.utc))

    DBOS.create_schedule(
        schedule_name="backfill-fall-back",
        workflow_fn=backfill_workflow,
        schedule="0 * * * * *",
        cron_timezone="America/New_York",
    )
    tz = ZoneInfo("America/New_York")
    start = datetime(2026, 11, 1, 1, 58, tzinfo=tz)
    end = datetime(2026, 11, 1, 1, end_minute, end_second, tzinfo=tz, fold=end_fold)
    if end_in_utc:
        end = end.astimezone(timezone.utc)
    handles = DBOS.backfill_schedule("backfill-fall-back", start, end)
    assert len(handles) == len(expected)
    for handle in handles:
        handle.get_result()

    assert sorted(t for t in received if start < t < end) == expected
    DBOS.delete_schedule("backfill-fall-back")


def test_trigger_schedule(dbos: DBOS) -> None:
    received: list[tuple[datetime, Any]] = []

    @DBOS.workflow()
    def trigger_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received.append((scheduled_at, ctx))

    DBOS.create_schedule(
        schedule_name="trigger-test",
        workflow_fn=trigger_workflow,
        schedule=daily_cron_far_from_now(),  # daily, can't fire during the test
        context=[1, 2, 3],
    )

    before = datetime.now(timezone.utc)
    handle = DBOS.trigger_schedule("trigger-test")
    after = datetime.now(timezone.utc)

    assert handle.workflow_id.startswith("sched-trigger-test-trigger-")
    handle.get_result()

    assert len(received) == 1
    assert before <= received[0][0] <= after
    assert received[0][1] == [1, 2, 3]

    # Nonexistent schedule
    with pytest.raises(DBOSException, match="does not exist"):
        DBOS.trigger_schedule("no-such-schedule")

    DBOS.delete_schedule("trigger-test")


def test_list_workflows_by_schedule_name(dbos: DBOS) -> None:
    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def manual_workflow() -> str:
        return "manual"

    # A directly-invoked workflow has no schedule_name and is not returned by
    # the schedule_name filter.
    manual_handle = DBOS.start_workflow(manual_workflow)
    assert manual_handle.get_result() == "manual"
    manual_status = DBOS.list_workflows(workflow_ids=[manual_handle.workflow_id])
    assert len(manual_status) == 1
    assert manual_status[0].schedule_name is None

    # Two distinct schedules sharing the same workflow function. schedule_name
    # is what distinguishes their runs, since both have the same name.
    for name in ("search-a", "search-b"):
        DBOS.create_schedule(
            schedule_name=name,
            workflow_fn=scheduled_workflow,
            schedule=daily_cron_far_from_now(),  # daily, can't fire during the test
        )

    handle_a = DBOS.trigger_schedule("search-a")
    handle_b = DBOS.trigger_schedule("search-b")
    handle_a.get_result()
    handle_b.get_result()

    # Filter by a single schedule name
    runs_a = DBOS.list_workflows(schedule_name="search-a")
    assert len(runs_a) == 1
    assert runs_a[0].workflow_id == handle_a.workflow_id
    assert runs_a[0].schedule_name == "search-a"
    assert runs_a[0].name == scheduled_workflow.dbos_function_name  # type: ignore

    # Filter by a list of schedule names
    runs_both = DBOS.list_workflows(schedule_name=["search-a", "search-b"])
    assert {w.workflow_id for w in runs_both} == {
        handle_a.workflow_id,
        handle_b.workflow_id,
    }
    assert all(w.schedule_name in ("search-a", "search-b") for w in runs_both)

    # A schedule name that produced no runs returns nothing
    assert DBOS.list_workflows(schedule_name="never-fired") == []

    DBOS.delete_schedule("search-a")
    DBOS.delete_schedule("search-b")


def test_client_schedule_crud(client: DBOSClient) -> None:
    # Create a schedule with context and timezone
    client.create_schedule(
        schedule_name="client-schedule",
        workflow_name="some.workflow",
        schedule="* * * * *",
        context={"tenant": "acme"},
        cron_timezone="Asia/Tokyo",
    )

    # List schedules and verify
    schedules = client.list_schedules()
    assert len(schedules) == 1
    assert schedules[0]["schedule_name"] == "client-schedule"
    assert schedules[0]["workflow_name"] == "some.workflow"
    assert schedules[0]["schedule"] == "* * * * *"
    assert schedules[0]["context"] == {"tenant": "acme"}
    assert schedules[0]["workflow_class_name"] is None
    assert schedules[0]["cron_timezone"] == "Asia/Tokyo"

    # Get schedule by name
    sched = client.get_schedule("client-schedule")
    assert sched is not None
    assert sched["schedule_name"] == "client-schedule"
    assert sched["schedule_id"] == schedules[0]["schedule_id"]
    assert sched["context"] == {"tenant": "acme"}
    assert sched["workflow_class_name"] is None
    assert sched["cron_timezone"] == "Asia/Tokyo"

    # Get nonexistent schedule
    assert client.get_schedule("nonexistent") is None

    # Reject invalid cron expression
    with pytest.raises(DBOSException, match="Invalid cron schedule"):
        client.create_schedule(
            schedule_name="bad-schedule",
            workflow_name="some.workflow",
            schedule="not a cron",
        )

    # Reject invalid timezone
    with pytest.raises(DBOSException, match="Invalid timezone"):
        client.create_schedule(
            schedule_name="bad-tz",
            workflow_name="some.workflow",
            schedule="* * * * *",
            cron_timezone="Fake/Zone",
        )

    # --- list_schedules filters ---
    client.create_schedule(
        schedule_name="client-other",
        workflow_name="other.workflow",
        schedule="0 0 * * *",
    )
    client.pause_schedule("client-other")

    # Filter by status
    assert len(client.list_schedules(status="ACTIVE")) == 1
    assert (
        client.list_schedules(status="ACTIVE")[0]["schedule_name"] == "client-schedule"
    )
    assert len(client.list_schedules(status="PAUSED")) == 1
    assert len(client.list_schedules(status=["ACTIVE", "PAUSED"])) == 2

    # Filter by workflow_name
    assert len(client.list_schedules(workflow_name="some.workflow")) == 1
    assert len(client.list_schedules(workflow_name="other.workflow")) == 1
    assert (
        len(client.list_schedules(workflow_name=["some.workflow", "other.workflow"]))
        == 2
    )

    # Filter by schedule_name_prefix
    assert len(client.list_schedules(schedule_name_prefix="client-s")) == 1
    assert len(client.list_schedules(schedule_name_prefix="client-o")) == 1
    assert len(client.list_schedules(schedule_name_prefix="client-")) == 2
    assert (
        len(client.list_schedules(schedule_name_prefix=["client-s", "client-o"])) == 2
    )

    # Combine filters
    assert (
        len(client.list_schedules(status="ACTIVE", workflow_name="some.workflow")) == 1
    )
    assert (
        len(client.list_schedules(status="PAUSED", workflow_name="some.workflow")) == 0
    )

    # Delete schedules
    client.delete_schedule("client-other")
    client.delete_schedule("client-schedule")
    assert client.get_schedule("client-schedule") is None
    assert len(client.list_schedules()) == 0


def test_client_schedules_need_a_partition_key_on_a_partitioned_queue(
    client: DBOSClient,
) -> None:
    # A partitioned queue never dequeues a run with no partition key, so the client refuses it, as DBOS does.
    DBOS.register_queue("client_partitioned", partition_concurrency=1)
    DBOS.register_queue("client_plain")
    unkeyed: ClientScheduleInput = {
        "schedule_name": "client-partitioned",
        "workflow_name": "wf.a",
        "schedule": "0 0 * * *",
        "queue_name": "client_partitioned",
    }
    with pytest.raises(DBOSException, match="needs a queue_partition_key"):
        client.create_schedule(
            schedule_name="client-partitioned",
            workflow_name="wf.a",
            schedule="0 0 * * *",
            queue_name="client_partitioned",
        )
    with pytest.raises(DBOSException, match="needs a queue_partition_key"):
        client.apply_schedules([unkeyed])
    assert client.list_schedules() == []

    client.create_schedule(
        schedule_name="client-partitioned",
        workflow_name="wf.a",
        schedule="0 0 * * *",
        queue_name="client_partitioned",
        queue_partition_key="p",
    )
    client.apply_schedules(
        [{**unkeyed, "schedule_name": "client-plain", "queue_name": "client_plain"}]
    )
    by_name = {s["schedule_name"]: s for s in client.list_schedules()}
    assert by_name["client-partitioned"]["queue_partition_key"] == "p"
    assert by_name["client-plain"]["queue_partition_key"] is None


def test_client_apply_schedules(client: DBOSClient) -> None:
    # Apply two schedules at once (sched-b has automatic_backfill and timezone)
    client.apply_schedules(
        [
            {
                "schedule_name": "sched-a",
                "workflow_name": "wf.a",
                "schedule": "* * * * *",
                "context": {"region": "eu"},
            },
            {
                "schedule_name": "sched-b",
                "workflow_name": "wf.b",
                "schedule": "0 0 * * *",
                "context": None,
                "automatic_backfill": True,
                "cron_timezone": "America/Los_Angeles",
            },
        ]
    )
    schedules = client.list_schedules()
    assert len(schedules) == 2
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["sched-a"]["schedule"] == "* * * * *"
    assert by_name["sched-a"]["context"] == {"region": "eu"}
    assert by_name["sched-a"]["automatic_backfill"] is False
    assert by_name["sched-a"]["cron_timezone"] is None
    assert by_name["sched-b"]["workflow_name"] == "wf.b"
    assert by_name["sched-b"]["context"] is None
    assert by_name["sched-b"]["automatic_backfill"] is True
    assert by_name["sched-b"]["cron_timezone"] == "America/Los_Angeles"

    # Replace sched-a, add sched-c
    client.apply_schedules(
        [
            {
                "schedule_name": "sched-a",
                "workflow_name": "wf.a",
                "schedule": "0 * * * *",
                "context": None,
            },
            {
                "schedule_name": "sched-c",
                "workflow_name": "wf.c",
                "schedule": "*/5 * * * *",
                "context": [1, 2],
            },
        ]
    )
    schedules = client.list_schedules()
    assert len(schedules) == 3
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["sched-a"]["schedule"] == "0 * * * *"
    assert by_name["sched-a"]["context"] is None
    assert by_name["sched-c"]["schedule"] == "*/5 * * * *"
    assert by_name["sched-c"]["context"] == [1, 2]

    # Reject invalid cron
    with pytest.raises(DBOSException, match="Invalid cron schedule"):
        client.apply_schedules(
            [
                {
                    "schedule_name": "bad",
                    "workflow_name": "wf.x",
                    "schedule": "not a cron",
                    "context": None,
                }
            ]
        )

    # Reject missing required fields
    with pytest.raises(DBOSException, match="missing required field 'schedule_name'"):
        client.apply_schedules(
            [{"workflow_name": "wf.x", "schedule": "* * * * *", "context": None}]
        )
    with pytest.raises(DBOSException, match="missing required field 'workflow_name'"):
        client.apply_schedules(
            [{"schedule_name": "x", "schedule": "* * * * *", "context": None}]
        )
    with pytest.raises(DBOSException, match="missing required field 'schedule'"):
        client.apply_schedules(
            [{"schedule_name": "x", "workflow_name": "wf.x", "context": None}]
        )

    # Clean up
    client.delete_schedule("sched-a")
    client.delete_schedule("sched-b")
    client.delete_schedule("sched-c")
    assert len(client.list_schedules()) == 0


def test_client_apply_schedules_optional_context(client: DBOSClient) -> None:
    # Regression for #747: context is optional in ClientScheduleInput (total=False),
    # so omitting it must default to None instead of raising KeyError, and the
    # scheduled workflow must actually run with that None context.
    received: list[tuple[datetime, Any]] = []

    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received.append((scheduled_at, ctx))

    # Note: no "context" key at all. Daily cron so it only runs when triggered.
    client.apply_schedules(
        [
            {
                "schedule_name": "no-context",
                "workflow_name": scheduled_workflow.__qualname__,
                "schedule": "0 0 * * *",
            }
        ]
    )
    schedules = client.list_schedules()
    assert len(schedules) == 1
    assert schedules[0]["schedule_name"] == "no-context"
    assert schedules[0]["context"] is None

    # Trigger the schedule and confirm the workflow runs with the defaulted None context.
    client.trigger_schedule("no-context").get_result()
    assert len(received) == 1
    assert received[0][1] is None

    client.delete_schedule("no-context")
    assert len(client.list_schedules()) == 0


def test_client_backfill_schedule(client: DBOSClient) -> None:
    received: list[tuple[datetime, Any]] = []

    @DBOS.workflow()
    def backfill_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received.append((scheduled_at, ctx))

    client.create_schedule(
        schedule_name="client-backfill",
        workflow_name=backfill_workflow.__qualname__,
        schedule="0 * * * *",
        context={"source": "client"},
    )

    start = datetime(2025, 6, 1, 0, 30, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)
    handles = client.backfill_schedule("client-backfill", start, end)
    assert len(handles) == 3

    for h in handles:
        h.get_result()

    # Filter to the window: the live schedule may also fire if the test crosses a top-of-hour
    backfilled = [(t, c) for t, c in received if start <= t < end]
    expected = [datetime(2025, 6, 1, h, 0, 0, tzinfo=timezone.utc) for h in range(1, 4)]
    assert sorted(t for t, _ in backfilled) == expected
    assert all(ctx == {"source": "client"} for _, ctx in backfilled)

    client.delete_schedule("client-backfill")


def test_client_trigger_schedule(client: DBOSClient) -> None:
    received: list[tuple[datetime, Any]] = []

    @DBOS.workflow()
    def trigger_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received.append((scheduled_at, ctx))

    client.create_schedule(
        schedule_name="client-trigger",
        workflow_name=trigger_workflow.__qualname__,
        schedule=daily_cron_far_from_now(),  # daily, can't fire during the test
        context="trigger-ctx",
    )

    before = datetime.now(timezone.utc)
    handle = client.trigger_schedule("client-trigger")
    after = datetime.now(timezone.utc)

    assert handle.workflow_id.startswith("sched-client-trigger-trigger-")
    handle.get_result()

    assert len(received) == 1
    assert before <= received[0][0] <= after
    assert received[0][1] == "trigger-ctx"

    client.delete_schedule("client-trigger")


def test_pause_resume_schedule(dbos: DBOS) -> None:
    wf_counter: int = 0

    @DBOS.workflow()
    def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
        nonlocal wf_counter
        wf_counter += 1

    DBOS.create_schedule(
        schedule_name="pause-test",
        workflow_fn=scheduled_workflow,
        schedule="* * * * * *",
    )

    def check_fired() -> None:
        assert wf_counter >= 1

    retry_until_success(check_fired)

    # Pause the schedule
    DBOS.pause_schedule("pause-test")
    sched = DBOS.get_schedule("pause-test")
    assert sched is not None
    assert sched["status"] == "PAUSED"

    # Wait for the scheduler loop to detect the pause and drop the schedule
    time.sleep(3)
    count_after_pause = wf_counter
    time.sleep(3)
    assert wf_counter == count_after_pause

    # Resume the schedule
    DBOS.resume_schedule("pause-test")
    sched = DBOS.get_schedule("pause-test")
    assert sched is not None
    assert sched["status"] == "ACTIVE"

    def check_fired_after_resume() -> None:
        assert wf_counter > count_after_pause

    retry_until_success(check_fired_after_resume)

    DBOS.delete_schedule("pause-test")


def test_client_pause_resume_schedule(client: DBOSClient) -> None:
    client.create_schedule(
        schedule_name="client-pause",
        workflow_name="some.workflow",
        schedule="0 0 * * *",
    )

    # Pause
    client.pause_schedule("client-pause")
    sched = client.get_schedule("client-pause")
    assert sched is not None
    assert sched["status"] == "PAUSED"

    # Resume
    client.resume_schedule("client-pause")
    sched = client.get_schedule("client-pause")
    assert sched is not None
    assert sched["status"] == "ACTIVE"

    client.delete_schedule("client-pause")


@pytest.mark.asyncio
async def test_schedule_crud_async(dbos: DBOS) -> None:
    received: list[Any] = []

    @DBOS.workflow()
    async def my_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received.append(ctx)

    @DBOS.workflow()
    async def my_workflow_b(scheduled_at: datetime, ctx: Any) -> None:
        pass

    await DBOS.create_schedule_async(
        schedule_name="async-schedule",
        workflow_fn=my_workflow,
        schedule="* * * * * *",
        context={"async": True},
    )

    schedules = await DBOS.list_schedules_async()
    assert len(schedules) == 1
    assert schedules[0]["schedule_name"] == "async-schedule"
    assert schedules[0]["context"] == {"async": True}

    sched = await DBOS.get_schedule_async("async-schedule")
    assert sched is not None
    assert sched["schedule"] == "* * * * * *"
    assert sched["context"] == {"async": True}

    assert await DBOS.get_schedule_async("nonexistent") is None

    await DBOS.pause_schedule_async("async-schedule")
    sched = await DBOS.get_schedule_async("async-schedule")
    assert sched is not None and sched["status"] == "PAUSED"
    await DBOS.resume_schedule_async("async-schedule")
    sched = await DBOS.get_schedule_async("async-schedule")
    assert sched is not None and sched["status"] == "ACTIVE"

    # Filters work through async path
    assert len(await DBOS.list_schedules_async(status="ACTIVE")) == 1
    assert len(await DBOS.list_schedules_async(schedule_name_prefix="async-")) == 1
    assert len(await DBOS.list_schedules_async(schedule_name_prefix="nope-")) == 0

    # Verify the schedule actually fires
    def check_fired() -> None:
        assert len(received) >= 2
        assert all(c == {"async": True} for c in received)

    retry_until_success(check_fired)

    await DBOS.delete_schedule_async("async-schedule")
    assert await DBOS.get_schedule_async("async-schedule") is None
    assert len(await DBOS.list_schedules_async()) == 0

    # Test apply_schedules_async
    await DBOS.apply_schedules_async(
        [
            {
                "schedule_name": "async-sched-a",
                "workflow_fn": my_workflow,
                "schedule": "* * * * *",
                "context": {"region": "us"},
            },
            {
                "schedule_name": "async-sched-b",
                "workflow_fn": my_workflow_b,
                "schedule": "0 0 * * *",
                "context": None,
                "automatic_backfill": True,
                "cron_timezone": "Europe/London",
            },
        ]
    )
    schedules = await DBOS.list_schedules_async()
    assert len(schedules) == 2
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["async-sched-a"]["schedule"] == "* * * * *"
    assert by_name["async-sched-a"]["context"] == {"region": "us"}
    assert by_name["async-sched-a"]["automatic_backfill"] is False
    assert by_name["async-sched-a"]["cron_timezone"] is None
    assert by_name["async-sched-b"]["schedule"] == "0 0 * * *"
    assert by_name["async-sched-b"]["context"] is None
    assert by_name["async-sched-b"]["automatic_backfill"] is True
    assert by_name["async-sched-b"]["cron_timezone"] == "Europe/London"

    # Replace async-sched-a, add async-sched-c
    await DBOS.apply_schedules_async(
        [
            {
                "schedule_name": "async-sched-a",
                "workflow_fn": my_workflow,
                "schedule": "0 * * * *",
                "context": None,
            },
            {
                "schedule_name": "async-sched-c",
                "workflow_fn": my_workflow_b,
                "schedule": "*/5 * * * *",
                "context": [1, 2, 3],
            },
        ]
    )
    schedules = await DBOS.list_schedules_async()
    assert len(schedules) == 3
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["async-sched-a"]["schedule"] == "0 * * * *"
    assert by_name["async-sched-a"]["context"] is None
    assert by_name["async-sched-c"]["schedule"] == "*/5 * * * *"
    assert by_name["async-sched-c"]["context"] == [1, 2, 3]

    # Clean up
    await DBOS.delete_schedule_async("async-sched-a")
    await DBOS.delete_schedule_async("async-sched-b")
    await DBOS.delete_schedule_async("async-sched-c")
    assert len(await DBOS.list_schedules_async()) == 0


@pytest.mark.asyncio
async def test_client_schedule_crud_async(client: DBOSClient) -> None:
    await client.create_schedule_async(
        schedule_name="async-client",
        workflow_name="some.workflow",
        schedule="0 0 * * *",
        context=42,
    )

    schedules = await client.list_schedules_async()
    assert len(schedules) == 1
    assert schedules[0]["schedule_name"] == "async-client"
    assert schedules[0]["context"] == 42

    sched = await client.get_schedule_async("async-client")
    assert sched is not None
    assert sched["workflow_name"] == "some.workflow"
    assert sched["context"] == 42

    assert await client.get_schedule_async("nonexistent") is None

    await client.pause_schedule_async("async-client")
    sched = await client.get_schedule_async("async-client")
    assert sched is not None and sched["status"] == "PAUSED"
    await client.resume_schedule_async("async-client")
    sched = await client.get_schedule_async("async-client")
    assert sched is not None and sched["status"] == "ACTIVE"

    # Filters work through async path
    assert len(await client.list_schedules_async(status="ACTIVE")) == 1
    assert len(await client.list_schedules_async(workflow_name="some.workflow")) == 1
    assert len(await client.list_schedules_async(workflow_name="other")) == 0

    await client.delete_schedule_async("async-client")
    assert await client.get_schedule_async("async-client") is None
    assert len(await client.list_schedules_async()) == 0

    # Test apply_schedules_async
    await client.apply_schedules_async(
        [
            {
                "schedule_name": "async-client-a",
                "workflow_name": "wf.a",
                "schedule": "* * * * *",
                "context": {"region": "eu"},
            },
            {
                "schedule_name": "async-client-b",
                "workflow_name": "wf.b",
                "schedule": "0 0 * * *",
                "context": None,
                "automatic_backfill": True,
                "cron_timezone": "America/Los_Angeles",
            },
        ]
    )
    schedules = await client.list_schedules_async()
    assert len(schedules) == 2
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["async-client-a"]["schedule"] == "* * * * *"
    assert by_name["async-client-a"]["context"] == {"region": "eu"}
    assert by_name["async-client-a"]["automatic_backfill"] is False
    assert by_name["async-client-a"]["cron_timezone"] is None
    assert by_name["async-client-b"]["schedule"] == "0 0 * * *"
    assert by_name["async-client-b"]["context"] is None
    assert by_name["async-client-b"]["automatic_backfill"] is True
    assert by_name["async-client-b"]["cron_timezone"] == "America/Los_Angeles"

    # Replace async-client-a, add async-client-c
    await client.apply_schedules_async(
        [
            {
                "schedule_name": "async-client-a",
                "workflow_name": "wf.a",
                "schedule": "0 * * * *",
                "context": None,
            },
            {
                "schedule_name": "async-client-c",
                "workflow_name": "wf.c",
                "schedule": "*/5 * * * *",
                "context": [1, 2],
            },
        ]
    )
    schedules = await client.list_schedules_async()
    assert len(schedules) == 3
    by_name = {s["schedule_name"]: s for s in schedules}
    assert by_name["async-client-a"]["schedule"] == "0 * * * *"
    assert by_name["async-client-a"]["context"] is None
    assert by_name["async-client-c"]["schedule"] == "*/5 * * * *"
    assert by_name["async-client-c"]["context"] == [1, 2]

    # Clean up
    await client.delete_schedule_async("async-client-a")
    await client.delete_schedule_async("async-client-b")
    await client.delete_schedule_async("async-client-c")
    assert len(await client.list_schedules_async()) == 0


def test_static_class_method_schedule(dbos: DBOS) -> None:
    received: list[Any] = []

    @DBOS.dbos_class()
    class MyScheduledClass:
        @staticmethod
        @DBOS.workflow()
        def scheduled_wf(scheduled_at: datetime, ctx: Any) -> None:
            received.append(ctx)

    DBOS.create_schedule(
        schedule_name="static-class-schedule",
        workflow_fn=MyScheduledClass.scheduled_wf,
        schedule="* * * * * *",
        context={"class": True},
    )

    sched = DBOS.get_schedule("static-class-schedule")
    assert sched is not None
    # Static methods should not have a class name set
    assert sched["workflow_name"] == MyScheduledClass.scheduled_wf.__qualname__
    assert sched["workflow_class_name"] is None
    assert sched["context"] == {"class": True}

    def check_fired() -> None:
        assert len(received) >= 2
        assert all(c == {"class": True} for c in received)

    retry_until_success(check_fired)

    # Trigger should work for static class methods
    handle = DBOS.trigger_schedule("static-class-schedule")
    handle.get_result()
    assert received[-1] == {"class": True}

    # Backfill should work for static class methods
    start = datetime(2025, 1, 1, 0, 30, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)
    DBOS.delete_schedule("static-class-schedule")
    DBOS.create_schedule(
        schedule_name="static-class-backfill",
        workflow_fn=MyScheduledClass.scheduled_wf,
        schedule="0 * * * *",
        context={"backfill": True},
    )
    handles = DBOS.backfill_schedule("static-class-backfill", start, end)
    assert len(handles) == 3
    for h in handles:
        h.get_result()

    DBOS.delete_schedule("static-class-backfill")


def test_classmethod_schedule(dbos: DBOS) -> None:
    received: list[Any] = []

    @DBOS.dbos_class()
    class MyClassMethodSchedule:
        @classmethod
        @DBOS.workflow()
        def scheduled_wf(cls, scheduled_at: datetime, ctx: Any) -> None:
            assert DBOS.workflow_id
            status = DBOS.get_workflow_status(DBOS.workflow_id)
            assert status
            assert status.queue_name == INTERNAL_QUEUE_NAME
            received.append(ctx)

    DBOS.create_schedule(
        schedule_name="classmethod-schedule",
        workflow_fn=MyClassMethodSchedule.scheduled_wf,
        schedule="* * * * * *",
        context={"cls": True},
    )

    sched = DBOS.get_schedule("classmethod-schedule")
    assert sched is not None
    # Class methods should have the class name set
    assert sched["workflow_name"] == MyClassMethodSchedule.scheduled_wf.__qualname__
    assert sched["workflow_class_name"] == MyClassMethodSchedule.__qualname__
    assert sched["context"] == {"cls": True}

    def check_fired() -> None:
        assert len(received) >= 2
        assert all(c == {"cls": True} for c in received)

    retry_until_success(check_fired)

    # Trigger should work for class methods
    handle = DBOS.trigger_schedule("classmethod-schedule")
    handle.get_result()
    assert received[-1] == {"cls": True}

    # Backfill should work for class methods
    start = datetime(2025, 1, 1, 0, 30, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)
    DBOS.delete_schedule("classmethod-schedule")
    DBOS.create_schedule(
        schedule_name="classmethod-backfill",
        workflow_fn=MyClassMethodSchedule.scheduled_wf,
        schedule="0 * * * *",
        context={"backfill": True},
    )
    handles = DBOS.backfill_schedule("classmethod-backfill", start, end)
    assert len(handles) == 3
    for h in handles:
        h.get_result()

    DBOS.delete_schedule("classmethod-backfill")


def test_automatic_backfill_on_restart(
    config: DBOSConfig, cleanup_test_databases: None
) -> None:
    """Automatic backfill should enqueue missed executions when DBOS restarts."""
    received: list[datetime] = []

    DBOS.destroy(destroy_registry=True)
    dbos = DBOS(config=config)

    @DBOS.workflow()
    def hourly_workflow(scheduled_at: datetime, ctx: Any) -> None:
        received.append(scheduled_at)

    DBOS.launch()

    # Create a schedule with automatic_backfill enabled (hourly — won't fire naturally)
    DBOS.create_schedule(
        schedule_name="backfill-restart",
        workflow_fn=hourly_workflow,
        schedule="0 * * * *",
        context=None,
        automatic_backfill=True,
    )

    # Set last_fired_at to 3 hours ago, simulating that the scheduler was down
    three_hours_ago = datetime.now(timezone.utc) - timedelta(hours=3)
    dbos._sys_db.update_last_fired_at("backfill-restart", three_hours_ago.isoformat())

    # Verify the schedule metadata reflects our changes
    sched = DBOS.get_schedule("backfill-restart")
    assert sched is not None
    assert sched["automatic_backfill"] is True
    assert sched["last_fired_at"] is not None
    assert datetime.fromisoformat(sched["last_fired_at"]) == three_hours_ago

    # Destroy and relaunch DBOS — the scheduler should backfill on startup
    DBOS.destroy()
    dbos = DBOS(config=config)
    DBOS.launch()

    # Wait for the scheduler loop to pick up the schedule and backfill
    def check_backfilled() -> None:
        assert len(received) >= 3

    retry_until_success(check_backfilled)

    # Verify the backfilled times are the 3 hourly slots between last_fired_at and now
    fired_times = sorted(received)
    for t in fired_times[:3]:
        assert t > three_hours_ago
        assert t <= datetime.now(timezone.utc)
        assert t.minute == 0 and t.second == 0  # hourly cron fires at minute 0

    DBOS.delete_schedule("backfill-restart")
    DBOS.destroy(destroy_registry=True)


def test_instance_method_schedule_rejected(dbos: DBOS) -> None:
    @DBOS.dbos_class()
    class MyConfigured(DBOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("my-config")

        @DBOS.workflow()
        def scheduled_wf(self, scheduled_at: datetime, ctx: Any) -> None:
            pass

    inst = MyConfigured()

    with pytest.raises(
        DBOSException, match="Configured instance methods cannot be used"
    ):
        DBOS.create_schedule(
            schedule_name="instance-schedule",
            workflow_fn=inst.scheduled_wf,
            schedule="* * * * *",
        )


def test_schedule_with_queue_name(dbos: DBOS) -> None:
    DBOS.register_queue("scheduler-test-queue")
    received: list[Any] = []

    @DBOS.workflow()
    def queued_workflow(scheduled_at: datetime, ctx: Any) -> None:
        assert DBOS.workflow_id
        status = DBOS.get_workflow_status(DBOS.workflow_id)
        assert status
        assert status.queue_name == "scheduler-test-queue"
        received.append(ctx)

    # Reject undeclared queue name
    with pytest.raises(DBOSException, match="is not declared"):
        DBOS.create_schedule(
            schedule_name="bad-queue-schedule",
            workflow_fn=queued_workflow,
            schedule="0 0 * * *",
            queue_name="nonexistent-queue",
        )

    # Create a schedule with a valid queue name
    DBOS.create_schedule(
        schedule_name="queued-schedule",
        workflow_fn=queued_workflow,
        schedule="* * * * * *",
        context={"queued": True},
        queue_name="scheduler-test-queue",
    )

    # Verify queue_name is stored via get and list
    sched = DBOS.get_schedule("queued-schedule")
    assert sched is not None
    assert sched["queue_name"] == "scheduler-test-queue"
    schedules = DBOS.list_schedules()
    assert len(schedules) == 1
    assert schedules[0]["queue_name"] == "scheduler-test-queue"

    # Verify the schedule fires and workflows land on the specified queue
    def check_fired() -> None:
        assert len(received) >= 2
        assert all(c == {"queued": True} for c in received)

    retry_until_success(check_fired)

    # Trigger also uses the queue
    count_before = len(received)
    handle = DBOS.trigger_schedule("queued-schedule")
    handle.get_result()
    assert len(received) > count_before

    DBOS.delete_schedule("queued-schedule")

    # Schedule without queue_name should have None
    DBOS.create_schedule(
        schedule_name="no-queue-schedule",
        workflow_fn=queued_workflow,
        schedule="0 0 * * *",
    )
    sched = DBOS.get_schedule("no-queue-schedule")
    assert sched is not None
    assert sched["queue_name"] is None

    DBOS.delete_schedule("no-queue-schedule")


def test_scheduled_workflow_datetime_with_portable_serializer(
    config: DBOSConfig, cleanup_test_databases: None
) -> None:
    """Reproduces https://github.com/dbos-inc/dbos-transact-py/issues/697.

    With the portable JSON serializer, the scheduled-time first argument of a
    scheduled workflow is round-tripped through serialization when the workflow
    is enqueued (by cron, trigger, or recovery). Because the portable serializer
    encodes datetimes as RFC3339 strings, the workflow receives a `str` instead
    of the `datetime` it gets when invoked directly in-process.
    """
    config["serializer"] = DBOSPortableJSONSerializer()
    DBOS.destroy(destroy_registry=True)
    DBOS(config=config)
    DBOS.launch()
    try:
        received: list[tuple[Any, Any]] = []

        @DBOS.workflow()
        def scheduled_workflow(scheduled_at: datetime, ctx: Any) -> None:
            received.append((scheduled_at, ctx))

        DBOS.create_schedule(
            schedule_name="portable-schedule",
            workflow_fn=scheduled_workflow,
            schedule=daily_cron_far_from_now(),  # daily, can't fire during the test
            context={"env": "test"},
        )

        handle = DBOS.trigger_schedule("portable-schedule")
        handle.get_result()

        assert len(received) == 1
        scheduled_at, ctx = received[0]
        assert ctx == {"env": "test"}
        # BUG: with the portable serializer this is a `str`, not a `datetime`.
        assert isinstance(scheduled_at, datetime)

        DBOS.delete_schedule("portable-schedule")

        # Also exercise a class-method scheduled workflow: the leading `cls`
        # parameter must be skipped so the scheduled-time hint still aligns.
        cls_received: list[tuple[Any, Any]] = []

        @DBOS.dbos_class()
        class ScheduledClass:
            @classmethod
            @DBOS.workflow()
            def scheduled_wf(cls, scheduled_at: datetime, ctx: Any) -> None:
                cls_received.append((scheduled_at, ctx))

        DBOS.create_schedule(
            schedule_name="portable-class-schedule",
            workflow_fn=ScheduledClass.scheduled_wf,
            schedule=daily_cron_far_from_now(),  # daily, can't fire during the test
            context={"env": "cls"},
        )

        cls_handle = DBOS.trigger_schedule("portable-class-schedule")
        cls_handle.get_result()

        assert len(cls_received) == 1
        cls_scheduled_at, cls_ctx = cls_received[0]
        assert cls_ctx == {"env": "cls"}
        assert isinstance(cls_scheduled_at, datetime)

        DBOS.delete_schedule("portable-class-schedule")
    finally:
        DBOS.destroy(destroy_registry=True)


def simulate_db_restart(engine: Engine, downtime: float) -> None:
    # Get DB name
    with engine.connect() as connection:
        current_db = connection.execute(text("SELECT current_database()")).scalar()

    # Goal here is to disable connections to the DB for a while.
    #   Need a temp DB to do that and recover connectivity...
    temp_db_name = "temp_database_for_maintenance"

    # Retrieve the URL of the current engine
    main_db_url = engine.url

    # Modify the URL to point to the temporary database
    temp_db_url = main_db_url.set(database=temp_db_name)

    try:
        with engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as connection:
            # Create a temporary database
            connection.execute(text(f"CREATE DATABASE {temp_db_name};"))
    except Exception as e:
        print("Could not create temp db: ", e)

    temp_engine = create_engine(temp_db_url)
    with temp_engine.connect().execution_options(
        isolation_level="AUTOCOMMIT"
    ) as temp_connection:
        try:
            # Disable new connections to the database
            temp_connection.execute(
                text(f"ALTER DATABASE {current_db} WITH ALLOW_CONNECTIONS false;")
            )

            # Terminate all connections except the current one
            temp_connection.execute(
                text(
                    f"""
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE pid <> pg_backend_pid()
                AND datname = '{current_db}';
            """
                )
            )
        except Exception as e:
            print(f"Could not disable db {current_db}: ", e)

        time.sleep(downtime)

        # Re-enable new connections
        try:
            temp_connection.execute(
                text(f"ALTER DATABASE {current_db} WITH ALLOW_CONNECTIONS true;")
            )
        except Exception as e:
            print(f"Could not reenable db {current_db}: ", e)
    temp_engine.dispose()

    try:
        with engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as connection:
            # Clean up the temp DB
            connection.execute(
                text(
                    f"""
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE pid <> pg_backend_pid()
                AND datname = '{temp_db_name}';
            """
                )
            )

            # Drop temporary database
            connection.execute(text(f"DROP DATABASE {temp_db_name};"))
    except Exception as e:
        print(f"Could not clean up temp db {temp_db_name}: ", e)


def test_schedule_uses_latest_application_version(dbos: DBOS) -> None:
    newer_version = f"newer-{uuid.uuid4()}"
    dbos._sys_db.create_application_version(newer_version)
    dbos._sys_db.update_application_version_timestamp(
        newer_version, int(time.time() * 1000) + 1_000_000
    )

    @DBOS.workflow()
    def versioned_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    DBOS.create_schedule(
        schedule_name="latest-version-schedule",
        workflow_fn=versioned_workflow,
        schedule="* * * * * *",
    )

    def check_enqueued_on_latest_version() -> None:
        workflows = DBOS.list_workflows(
            workflow_id_prefix="sched-latest-version-schedule-",
            load_input=False,
            load_output=False,
        )
        assert len(workflows) >= 1
        assert all(wf.app_version == newer_version for wf in workflows)

    retry_until_success(check_enqueued_on_latest_version)


def test_schedule_survives_sysdb_downtime(
    dbos: DBOS, skip_with_sqlite: None, skip_with_sharding: None
) -> None:
    late_counter: int = 0

    @DBOS.workflow()
    def downtime_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def late_workflow(scheduled_at: datetime, ctx: Any) -> None:
        nonlocal late_counter
        late_counter += 1

    DBOS.create_schedule(
        schedule_name="downtime-schedule",
        workflow_fn=downtime_workflow,
        schedule="* * * * * *",
    )

    # last_fired_at is stamped once per tick, so it tracks the scheduler loop
    def read_last_fired() -> datetime:
        sched = DBOS.get_schedule("downtime-schedule")
        assert sched is not None and sched["last_fired_at"] is not None
        return datetime.fromisoformat(sched["last_fired_at"])

    retry_until_success(read_last_fired)

    simulate_db_restart(dbos._sys_db.engine, 2)

    fired_after_restart = retry_until_success(read_last_fired)

    # The scheduler loop must survive the outage and keep ticking
    def check_still_ticking() -> None:
        assert read_last_fired() > fired_after_restart

    retry_until_success(check_still_ticking)

    # The polling loop must survive too, so a schedule created after the outage is picked up
    DBOS.create_schedule(
        schedule_name="downtime-schedule-late",
        workflow_fn=late_workflow,
        schedule="* * * * * *",
    )

    def check_late_schedule_fired() -> None:
        assert late_counter >= 1

    retry_until_success(check_late_schedule_fired)


def test_schedule_failure_replays_recorded_error(dbos: DBOS) -> None:
    @DBOS.workflow()
    def target_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def setup_workflow() -> str:
        try:
            DBOS.create_schedule(
                schedule_name="nightly",
                workflow_fn=target_workflow,
                schedule="0 0 * * *",
            )
        except DBOSException:
            return "already-configured"
        return "newly-configured"

    DBOS.create_schedule(
        schedule_name="nightly", workflow_fn=target_workflow, schedule="0 0 * * *"
    )
    handle = DBOS.start_workflow(setup_workflow)
    assert handle.get_result() == "already-configured"
    steps = DBOS.list_workflow_steps(handle.workflow_id)
    assert [s["function_name"] for s in steps] == ["DBOS.createSchedule"]
    assert isinstance(steps[0]["error"], DBOSException)
    assert steps[0]["output"] is None

    # With the schedule gone, a replay re-raises the recorded error instead of re-creating it.
    DBOS.delete_schedule("nightly")
    replayed = reexecute_workflow_by_id(dbos, handle.workflow_id)
    assert replayed.get_result() == "already-configured"
    assert DBOS.get_schedule("nightly") is None


def test_schedule_transient_error_is_retried_not_recorded(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    @DBOS.workflow()
    def target_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def setup_workflow() -> str:
        try:
            DBOS.create_schedule(
                schedule_name="nightly",
                workflow_fn=target_workflow,
                schedule="0 0 * * *",
            )
        except Exception:
            return "failed"
        return "created"

    original_create = dbos._sys_db.create_schedule
    calls = {"count": 0}

    def flaky_create(*args: Any, **kwargs: Any) -> None:
        calls["count"] += 1
        if calls["count"] == 1:
            raise OperationalError(
                "INSERT", {}, Exception("connection lost"), connection_invalidated=True
            )
        original_create(*args, **kwargs)

    monkeypatch.setattr(dbos._sys_db, "create_schedule", flaky_create)
    handle = DBOS.start_workflow(setup_workflow)
    assert handle.get_result() == "created"
    assert calls["count"] == 2
    steps = DBOS.list_workflow_steps(handle.workflow_id)
    assert [s["function_name"] for s in steps] == ["DBOS.createSchedule"]
    assert steps[0]["error"] is None
    assert DBOS.get_schedule("nightly") is not None


def test_schedule_non_retriable_database_error_is_recorded(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    @DBOS.workflow()
    def target_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def setup_workflow() -> str:
        try:
            DBOS.create_schedule(
                schedule_name="nightly",
                workflow_fn=target_workflow,
                schedule="0 0 * * *",
            )
        except OperationalError:
            return "failed"
        return "created"

    original_create = dbos._sys_db.create_schedule

    def failing_create(*args: Any, **kwargs: Any) -> None:
        raise OperationalError("INSERT", {}, Exception("disk full"))

    monkeypatch.setattr(dbos._sys_db, "create_schedule", failing_create)
    handle = DBOS.start_workflow(setup_workflow)
    assert handle.get_result() == "failed"
    steps = DBOS.list_workflow_steps(handle.workflow_id)
    assert isinstance(steps[0]["error"], OperationalError)

    # Once retries give up, the error is the operation's answer: a replay re-raises it rather than re-running.
    monkeypatch.setattr(dbos._sys_db, "create_schedule", original_create)
    assert reexecute_workflow_by_id(dbos, handle.workflow_id).get_result() == "failed"
    assert DBOS.get_schedule("nightly") is None


@pytest.mark.skipif(
    not using_sharding(), reason="Only sharded runs check for lost keys"
)
def test_a_key_lost_on_the_scheduler_thread_is_reported(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, lost_shard_keys: List[str]
) -> None:
    """The sharded run's lost-key check sees DBOS's own threads, so a schedule that drops
    its key fails a test instead of quietly running under the test's key."""
    start = _ScheduleEntry.__init__

    def keyless(self: _ScheduleEntry, *args: Any, **kwargs: Any) -> None:
        start(self, *args, **kwargs)
        self.definition.shard_key = None

    monkeypatch.setattr(_ScheduleEntry, "__init__", keyless)

    @DBOS.workflow()
    def ticked(scheduled_at: datetime, ctx: Any) -> None:
        pass

    DBOS.create_schedule(
        schedule_name="keyless", workflow_fn=ticked, schedule="* * * * * *"
    )

    def reported() -> None:
        # The canary reports only service-path fallbacks, so this is the scheduler's own write.
        assert any(
            "sched-keyless-" in lost for lost in lost_shard_keys
        ), lost_shard_keys

    retry_until_success(reported)
    # Stop the schedule before forgiving what it reported.
    DBOS.destroy(destroy_registry=True)
    lost_shard_keys.clear()


def test_many_schedules_fire_from_one_thread(
    dbos: DBOS, skip_with_sqlite: None
) -> None:
    @DBOS.workflow()
    def ticked(scheduled_at: datetime, ctx: Any) -> None:
        pass

    def non_executor_threads() -> int:
        return sum(
            1 for t in threading.enumerate() if not t.name.startswith("dbos-executor-")
        )

    threads_before = non_executor_threads()
    names = [f"many-{i}" for i in range(100)]
    DBOS.apply_schedules(
        [
            {"schedule_name": n, "workflow_fn": ticked, "schedule": "* * * * * *"}
            for n in names
        ]
    )

    def all_fired() -> None:
        fired = DBOS.list_workflows(
            schedule_name=names, load_input=False, load_output=False
        )
        assert {w.schedule_name for w in fired} == set(names)

    retry_until_success(all_fired)
    # Schedules share one scheduler thread rather than getting a thread each.
    assert non_executor_threads() < threads_before + 10


def test_broken_schedules_do_not_stop_healthy_ones(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    @DBOS.workflow()
    def ticked(scheduled_at: datetime, ctx: Any) -> None:
        pass

    # "poison" fails every enqueue; "stale" has a context that can't be loaded.
    enqueue = dbos._sys_db.enqueue_scheduled_workflows

    def poisoned(statuses: Any, fired_at: Any) -> Any:
        if any(s["schedule_name"] == "poison" for s in statuses):
            raise DBOSException("poisoned tick")
        return enqueue(statuses, fired_at)

    monkeypatch.setattr(dbos._sys_db, "enqueue_scheduled_workflows", poisoned)
    monkeypatch.setattr(_FlakyContext, "broken", True)
    DBOS.apply_schedules(
        [
            {
                "schedule_name": name,
                "workflow_fn": ticked,
                "schedule": "* * * * * *",
                "context": context,
            }
            for name, context in (
                ("healthy", None),
                ("poison", None),
                ("stale", _FlakyContext(region="us")),
            )
        ]
    )

    def healthy_ticks() -> None:
        assert len(DBOS.list_workflows(schedule_name="healthy")) >= 2

    retry_until_success(healthy_ticks)
    assert DBOS.list_workflows(schedule_name="poison") == []
    assert DBOS.list_workflows(schedule_name="stale") == []
    poison = DBOS.get_schedule("poison")
    assert poison is not None and poison["last_fired_at"] is None

    # Once its context loads, the stale schedule starts firing with no definition change.
    monkeypatch.setattr(_FlakyContext, "broken", False)

    def stale_ticks() -> None:
        assert len(DBOS.list_workflows(schedule_name="stale")) >= 1

    retry_until_success(stale_ticks)


def _peer_sys_db(dbos: DBOS, config: DBOSConfig) -> SystemDatabase:
    """Another process's handle on this application's system database."""
    return SystemDatabase.create(
        system_database_url=cast(str, config["system_database_url"]),
        engine_kwargs={},
        engine=None,
        schema=dbos._sys_db.schema,
        serializer=DefaultSerializer(),
        executor_id="peer",
        use_listen_notify=False,
        app_name=dbos._sys_db.app_name,
        sharding=bool(config.get("sharding")),
    )


def test_only_the_lease_holder_fires_and_a_taker_fires_what_it_missed(
    dbos: DBOS,
    config: DBOSConfig,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
) -> None:
    """A second process's scheduler fires nothing while this one holds the lease; taking over
    after an outage, it fires every tick missed and none a poll showed fired."""
    peer = _peer_sys_db(dbos, config)
    prefix = "sched-lease-ticks-"
    # (process, scheduled time, wall-clock time of the attempt)
    attempts: List[Tuple[str, datetime, float]] = []

    def spy(name: str, sys_db: SystemDatabase) -> Any:
        enqueue = sys_db.enqueue_scheduled_workflows

        def recording(statuses: Any, fired_at: Any) -> Any:
            for status in statuses:
                if status["workflow_uuid"].startswith(prefix):
                    at = datetime.fromisoformat(status["workflow_uuid"][len(prefix) :])
                    attempts.append((name, at, time.time()))
            return enqueue(statuses, fired_at)

        return recording

    monkeypatch.setattr(
        dbos._sys_db, "enqueue_scheduled_workflows", spy("local", dbos._sys_db)
    )
    monkeypatch.setattr(peer, "enqueue_scheduled_workflows", spy("peer", peer))
    peer_leads = threading.Event()
    peer_stop = threading.Event()
    peer_thread = threading.Thread(
        target=dynamic_scheduler_loop, args=(peer_stop, peer, 1.0, peer_leads.is_set)
    )

    @DBOS.workflow()
    def lease_tick(scheduled_at: datetime, ctx: Any) -> None:
        pass

    try:
        peer_thread.start()
        DBOS.create_schedule(
            schedule_name="lease-ticks", workflow_fn=lease_tick, schedule="* * * * * *"
        )

        def local_fired(times: int) -> None:
            assert dbos._background_lease.held()
            assert len([a for a in attempts if a[0] == "local"]) >= times

        retry_until_success(lambda: local_fired(4), interval=0.5, max_attempts=30)
        assert not [a for a in attempts if a[0] == "peer"], attempts

        # This process stops its background jobs and scheduler, giving up the lease.
        dbos._background_jobs_stop_event.set()

        def lease_lost() -> None:
            assert not dbos._background_lease.held()

        retry_until_success(lease_lost, interval=0.1, max_attempts=50)
        lost_at = time.time()
        local_last = max(at for name, at, _ in attempts if name == "local")
        # An outage: nobody fires for a while, then the peer takes over.
        time.sleep(5)
        peer_leads.set()

        def peer_caught_up() -> None:
            assert any(
                name == "peer" and at.timestamp() > lost_at + 6
                for name, at, _ in attempts
            )

        retry_until_success(peer_caught_up, interval=0.5, max_attempts=30)
        assert not [a for a in attempts if a[0] == "local" and a[2] > lost_at]
        # The peer's polls showed local's ticks fired, so it fired only those after them.
        assert min(at for name, at, _ in attempts if name == "peer") > local_last
        fired = sorted(
            datetime.fromisoformat(w.workflow_id[len(prefix) :])
            for w in DBOS.list_workflows(schedule_name="lease-ticks")
        )
        assert fired == [
            fired[0] + timedelta(seconds=i) for i in range(len(fired))
        ], fired
    finally:
        peer_stop.set()
        peer_thread.join()
        peer.destroy()


def test_a_holder_losing_the_lease_mid_pass_fires_the_rest(
    dbos: DBOS,
    config: DBOSConfig,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
) -> None:
    """The lease is checked once per pass, so a holder losing it mid-pass still fires
    every tick that pass took."""
    # This process stops firing, so the peer alone fires.
    dbos._background_jobs_stop_event.set()
    peer = _peer_sys_db(dbos, config)
    monkeypatch.setattr(_scheduler, "_FIRE_BATCH_SIZE", 1)
    leads = threading.Event()
    leads.set()
    batches: List[str] = []
    enqueue = peer.enqueue_scheduled_workflows

    def losing_lease(statuses: Any, fired_at: Any) -> Any:
        batches.extend(status["workflow_uuid"] for status in statuses)
        leads.clear()
        return enqueue(statuses, fired_at)

    monkeypatch.setattr(peer, "enqueue_scheduled_workflows", losing_lease)

    @DBOS.workflow()
    def mid_pass_tick(scheduled_at: datetime, ctx: Any) -> None:
        pass

    names = [f"mid-pass-{i}" for i in range(3)]
    for name in names:
        DBOS.create_schedule(
            schedule_name=name, workflow_fn=mid_pass_tick, schedule="* * * * * *"
        )
    stop = threading.Event()
    thread = threading.Thread(
        target=dynamic_scheduler_loop, args=(stop, peer, 1.0, leads.is_set)
    )

    def mid_second() -> None:
        assert 0.1 < time.time() % 1 < 0.6

    try:
        # Away from a second boundary, so the peer's first poll arms all three for one tick.
        retry_until_success(mid_second, interval=0.01, max_attempts=200)
        thread.start()

        def fired_all() -> None:
            assert len(batches) >= 3

        retry_until_success(fired_all, interval=0.2, max_attempts=50)
        # One batch per schedule, all for the same tick, though the lease went after the first.
        ticks = {
            name: [
                w[len(f"sched-{name}-") :]
                for w in batches[:3]
                if w.startswith(f"sched-{name}-")
            ]
            for name in names
        }
        assert all(len(t) == 1 for t in ticks.values()), batches
        assert len({t[0] for t in ticks.values()}) == 1, batches
    finally:
        stop.set()
        thread.join()
        peer.destroy()


def test_schedules_fire_through_the_shutdown_drain(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A process draining at shutdown keeps firing, as it still holds the lock others wait on."""
    blocking_event = threading.Event()
    attempts: List[float] = []
    enqueue = dbos._sys_db.enqueue_scheduled_workflows

    def recording(statuses: Any, fired_at: Any) -> Any:
        attempts.append(time.time())
        return enqueue(statuses, fired_at)

    monkeypatch.setattr(dbos._sys_db, "enqueue_scheduled_workflows", recording)

    @DBOS.workflow()
    def drain_tick(scheduled_at: datetime, ctx: Any) -> None:
        pass

    @DBOS.workflow()
    def blocked() -> None:
        blocking_event.wait()

    DBOS.create_schedule(
        schedule_name="drain-ticks", workflow_fn=drain_tick, schedule="* * * * * *"
    )

    def fired() -> None:
        assert attempts

    retry_until_success(fired, interval=0.2, max_attempts=50)
    # Released inside the drain, so the workflow finishes before destroy returns.
    release = threading.Timer(3.0, blocking_event.set)
    DBOS.start_workflow(blocked)
    started = time.time()
    release.start()
    try:
        DBOS.destroy(workflow_completion_timeout_sec=6)
    finally:
        release.cancel()
        blocking_event.set()
    assert any(t > started + 2 for t in attempts), (started, attempts)


def test_a_starting_process_arms_from_the_last_fired_tick(dbos: DBOS) -> None:
    """A process's first poll arms each schedule after its last fired tick, back at most the
    startup look-back, so a tick missed while its leader died still fires; later arms start now.
    """
    # This process stops firing, so nothing else stamps these schedules.
    dbos._background_jobs_stop_event.set()

    @DBOS.workflow()
    def lookback_tick(scheduled_at: datetime, ctx: Any) -> None:
        pass

    now = datetime.now(timezone.utc).replace(microsecond=0)

    def create(name: str, last_fired: datetime) -> None:
        DBOS.create_schedule(
            schedule_name=name, workflow_fn=lookback_tick, schedule="* * * * * *"
        )
        dbos._sys_db.update_last_fired_at(name, last_fired.isoformat())

    create("lookback-recent", now - timedelta(seconds=5))
    create("lookback-stale", now - timedelta(hours=1))
    scheduler = _scheduler._Scheduler(dbos._sys_db)
    scheduler.poll()

    def armed(name: str) -> datetime:
        schedule = dbos._sys_db.get_schedule(name)
        assert schedule is not None
        return scheduler._entries[schedule["schedule_id"]].next_time

    # The tick after the last fired one, though it is already due.
    assert armed("lookback-recent") == now - timedelta(seconds=4)
    # Back no further than the look-back.
    floor = now - timedelta(seconds=_scheduler._STARTUP_LOOKBACK_SEC + 2)
    assert floor < armed("lookback-stale") < now - timedelta(seconds=20)
    # Armed on a later poll, as on a create or resume: from now.
    create("lookback-later", now - timedelta(seconds=5))
    scheduler.poll()
    assert armed("lookback-later") > now


def test_a_stopping_scheduler_leaves_the_rest_of_its_pass_due(
    dbos: DBOS,
    config: DBOSConfig,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
) -> None:
    """Firing stops between batches once stopping, leaving the rest of the pass due and
    unstamped for the process that takes over."""
    # This process stops firing, so only the peer's scheduler fires and stamps.
    dbos._background_jobs_stop_event.set()
    peer = _peer_sys_db(dbos, config)
    monkeypatch.setattr(_scheduler, "_FIRE_BATCH_SIZE", 1)
    stop = threading.Event()
    batches: List[str] = []
    enqueue = peer.enqueue_scheduled_workflows

    def stopping(statuses: Any, fired_at: Any) -> Any:
        batches.extend(status["workflow_uuid"] for status in statuses)
        stop.set()
        return enqueue(statuses, fired_at)

    monkeypatch.setattr(peer, "enqueue_scheduled_workflows", stopping)

    @DBOS.workflow()
    def stop_tick(scheduled_at: datetime, ctx: Any) -> None:
        pass

    names = [f"stop-pass-{i}" for i in range(3)]
    for name in names:
        DBOS.create_schedule(
            schedule_name=name, workflow_fn=stop_tick, schedule="* * * * * *"
        )
    try:
        scheduler = _scheduler._Scheduler(peer)
        scheduler.poll()

        def all_due() -> None:
            assert all(
                entry.next_time.timestamp() <= time.time()
                for entry in scheduler._entries.values()
            )

        retry_until_success(all_due, interval=0.1, max_attempts=50)
        scheduler.fire_due(stop)
        assert len(batches) == 1, batches
        assert len(scheduler._heap) == 3
        unstamped = [
            name
            for name in names
            if (schedule := peer.get_schedule(name)) is not None
            and schedule["last_fired_at"] is None
        ]
        assert len(unstamped) == 2, unstamped
    finally:
        peer.destroy()

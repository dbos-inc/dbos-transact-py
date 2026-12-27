import pytest

from dbos import DBOS, DBOSClient, ScheduleUpdate
from dbos._error import DBOSException


def test_update_schedule_keeps_identity_and_cursor(
    dbos: DBOS, client: DBOSClient
) -> None:
    client.create_schedule(
        schedule_name="jobs",
        workflow_name="run_jobs",
        schedule="0 0 1 1 *",
        context={"v": 1},
        cron_timezone="UTC",
    )
    client.pause_schedule("jobs")
    client._sys_db.update_last_fired_at("jobs", "2025-01-01T00:00:00+00:00")
    before = client.get_schedule("jobs")
    assert before is not None
    DBOS.update_schedule("jobs", {"schedule": "0 12 1 1 *"})
    client.update_schedule("jobs", {"automatic_backfill": True})
    assert client.get_schedule("jobs") == {
        **before,
        "schedule": "0 12 1 1 *",
        "automatic_backfill": True,
    }
    client.update_schedule("jobs", {"context": None, "cron_timezone": None})
    after = DBOS.get_schedule("jobs")
    assert after is not None
    assert after["context"] is None and after["cron_timezone"] is None
    assert after["status"] == "PAUSED"


def test_update_schedule_is_atomic(dbos: DBOS, client: DBOSClient) -> None:
    client.create_schedule(
        schedule_name="jobs", workflow_name="run_jobs", schedule="0 0 1 1 *"
    )
    before = client.get_schedule("jobs")
    with pytest.raises(DBOSException):
        DBOS.update_schedule("jobs", {"context": "bad", "queue_name": "missing-queue"})
    with pytest.raises(DBOSException):
        client.update_schedule("jobs", {"context": "bad", "schedule": "bad cron"})
    with pytest.raises(DBOSException):
        client.update_schedule("jobs", {"status": "ACTIVE"})  # type: ignore[typeddict-unknown-key]
    with pytest.raises(DBOSException):
        client.update_schedule("missing", {})
    assert client.get_schedule("jobs") == before


@pytest.mark.asyncio
async def test_update_schedule_async(dbos: DBOS, client: DBOSClient) -> None:
    await client.create_schedule_async(
        schedule_name="jobs", workflow_name="run_jobs", schedule="0 0 1 1 *"
    )
    await client.update_schedule_async("jobs", {"cron_timezone": "UTC"})
    await DBOS.update_schedule_async("jobs", {"context": "changed"})
    current = await client.get_schedule_async("jobs")
    assert current is not None
    assert current["context"] == "changed" and current["cron_timezone"] == "UTC"


def test_update_replay_does_not_restore_an_obsolete_definition(
    dbos: DBOS, client: DBOSClient
) -> None:
    from .conftest import reexecute_workflow_by_id

    @DBOS.workflow()
    def change() -> None:
        DBOS.update_schedule("jobs", {"context": "workflow"})

    client.create_schedule(
        schedule_name="jobs",
        workflow_name="run_jobs",
        schedule="0 0 1 1 *",
        context="initial",
    )
    handle = DBOS.start_workflow(change)
    handle.get_result()
    assert [
        s["function_name"] for s in DBOS.list_workflow_steps(handle.workflow_id)
    ] == ["DBOS.updateSchedule"]
    applied = client.get_schedule("jobs")
    assert applied is not None and applied["context"] == "workflow"
    client.update_schedule("jobs", {"context": "operator"})
    reexecute_workflow_by_id(dbos, handle.workflow_id).get_result()
    latest = client.get_schedule("jobs")
    assert latest is not None and latest["context"] == "operator"


def test_next_scheduler_poll_picks_up_definition(
    dbos: DBOS, client: DBOSClient
) -> None:
    from dbos import _scheduler

    client.create_schedule(
        schedule_name="jobs",
        workflow_name="run_jobs",
        schedule="0 0 1 1 *",
        context="old",
    )
    scheduler = _scheduler._Scheduler(dbos._sys_db)
    scheduler.poll()
    before = client.get_schedule("jobs")
    assert before is not None
    key = before["schedule_id"]
    assert scheduler._entries[key].definition.context == "old"
    client.update_schedule("jobs", {"context": "new", "schedule": "0 12 1 1 *"})
    assert scheduler._entries[key].definition.context == "old"
    scheduler.poll()
    assert scheduler._entries[key].definition.context == "new"
    assert scheduler._entries[key].next_time.hour == 12


def test_async_client_update_is_one_durable_step(
    dbos: DBOS, client: DBOSClient
) -> None:
    from .conftest import reexecute_workflow_by_id

    @DBOS.workflow()
    async def configure() -> str:
        await client.update_schedule_async("jobs", {"context": "workflow"})
        return "updated"

    client.create_schedule(
        schedule_name="jobs", workflow_name="run_jobs", schedule="0 0 1 1 *"
    )
    handle = DBOS.start_workflow(configure)
    assert DBOS.get_result(handle.workflow_id) == "updated"
    assert [
        s["function_name"] for s in DBOS.list_workflow_steps(handle.workflow_id)
    ] == ["DBOSClient.updateSchedule"]
    current = client.get_schedule("jobs")
    assert current is not None and current["context"] == "workflow"
    client.update_schedule("jobs", {"context": "operator"})
    reexecute_workflow_by_id(dbos, handle.workflow_id).get_result()
    latest = client.get_schedule("jobs")
    assert latest is not None and latest["context"] == "operator"


def test_update_preserves_queue_partition(dbos: DBOS, client: DBOSClient) -> None:
    client.create_schedule(
        schedule_name="partitioned",
        workflow_name="run_jobs",
        schedule="0 0 1 1 *",
        queue_name="region",
        queue_partition_key="west",
    )
    before = client.get_schedule("partitioned")
    assert before is not None
    with pytest.raises(DBOSException, match="queue_partition_key"):
        DBOS.update_schedule("partitioned", {"context": "bad", "queue_name": None})
    with pytest.raises(DBOSException, match="queue name"):
        client.update_schedule("partitioned", {"queue_name": ""})
    assert client.get_schedule("partitioned") == before


def test_disjoint_updates_keep_both_changes(dbos: DBOS, client: DBOSClient) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    client.create_schedule(
        schedule_name="jobs", workflow_name="run_jobs", schedule="0 0 1 1 *"
    )
    before = client.get_schedule("jobs")
    assert before is not None
    start = Barrier(2, timeout=5)

    def update(patch: ScheduleUpdate) -> None:
        start.wait()
        client.update_schedule("jobs", patch)

    changes: list[ScheduleUpdate] = [
        {"context": "new"},
        {"cron_timezone": "America/New_York"},
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(update, changes))
    assert client.get_schedule("jobs") == {**before, **changes[0], **changes[1]}

"""The workflow barrier observes completion, not the result of each child."""

import asyncio
import threading
from unittest.mock import patch

import pytest

from dbos import DBOS

from .conftest import reexecute_workflow_by_id


def test_wait_all_deduplicates_polls_not_handles(dbos: DBOS) -> None:
    @DBOS.workflow()
    def child(value: int) -> int:
        return value

    first = DBOS.start_workflow(child, 1)
    second = DBOS.start_workflow(child, 2)
    assert [first.get_result(), second.get_result()] == [1, 2]
    handles = [second, first, second]
    db = dbos._sys_db
    with patch.object(
        db, "get_workflow_status_values", wraps=db.get_workflow_status_values
    ) as read:
        assert DBOS.wait_all([]) == []
        done = DBOS.wait_all(handles)
        read.assert_called_once_with([second.workflow_id, first.workflow_id])
    assert all(a is b for a, b in zip(done, handles))
    assert [h.get_result() for h in done] == [2, 1, 2]


def test_wait_all_checkpoints_one_barrier(dbos: DBOS) -> None:
    @DBOS.workflow()
    def child(n: int) -> int:
        return n

    @DBOS.workflow()
    def parent() -> int:
        handles = [DBOS.start_workflow(child, i) for i in range(3)]
        return len(DBOS.wait_all(handles, polling_interval_sec=0.01))

    handle = DBOS.start_workflow(parent)
    assert handle.get_result() == 3
    names = [
        step["function_name"] for step in DBOS.list_workflow_steps(handle.workflow_id)
    ]
    assert names.count("DBOS.waitAll") == 1
    with patch.object(
        dbos._sys_db, "await_all_workflow_ids", side_effect=AssertionError("repolled")
    ):
        assert reexecute_workflow_by_id(dbos, handle.workflow_id).get_result() == 3


@pytest.mark.asyncio
async def test_wait_all_keeps_pending_ids_and_leaves_errors_to_get_result(
    dbos: DBOS,
) -> None:
    release = asyncio.Event()
    polled = threading.Event()

    @DBOS.workflow()
    async def child(fail: bool) -> int:
        if fail:
            raise ValueError("child failure")
        await release.wait()
        return 12

    failed = await DBOS.start_workflow_async(child, True)
    with pytest.raises(ValueError, match="child failure"):
        await failed.get_result()
    pending = await DBOS.start_workflow_async(child, False)
    db = dbos._sys_db
    original = db.get_workflow_status_values

    def read(ids: list[str]) -> dict[str, str]:
        if ids == [pending.workflow_id]:
            polled.set()
        return original(ids)

    with patch.object(db, "get_workflow_status_values", side_effect=read):
        task = asyncio.create_task(
            DBOS.wait_all_async([failed, pending], polling_interval_sec=0.02)
        )
        try:
            assert await asyncio.to_thread(polled.wait, 5)
            assert not task.done()
        finally:
            release.set()
        done = await asyncio.wait_for(task, 5)
    assert done == [failed, pending]
    assert await done[1].get_result() == 12
    with pytest.raises(ValueError, match="child failure"):
        await done[0].get_result()


@pytest.mark.asyncio
async def test_wait_all_async_cancel_only_releases_the_waiter(dbos: DBOS) -> None:
    release = asyncio.Event()
    entered = asyncio.Event()

    @DBOS.workflow()
    async def child() -> str:
        await release.wait()
        return "finished"

    assert await DBOS.wait_all_async([]) == []
    handle = await DBOS.start_workflow_async(child)
    original = dbos._sys_db._await_status

    async def watch(*args: object) -> None:
        entered.set()
        await original(*args)  # type: ignore[arg-type]

    try:
        with patch.object(dbos._sys_db, "_await_status", side_effect=watch):
            waiting = asyncio.create_task(
                DBOS.wait_all_async([handle], polling_interval_sec=0.02)
            )
            await asyncio.wait_for(entered.wait(), 5)
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting
    finally:
        release.set()
    assert await asyncio.wait_for(handle.get_result(), 5) == "finished"


def test_await_all_observes_caller_cancellation(dbos: DBOS) -> None:
    from dbos._error import DBOSWorkflowCancelledError

    db = dbos._sys_db
    with patch.object(
        db,
        "get_workflow_status_values",
        return_value={"parent": "CANCELLED", "child": "PENDING"},
    ):
        with pytest.raises(DBOSWorkflowCancelledError):
            db.await_all_workflow_ids(["child"], 0.01, "parent")


def test_barrier_waits_for_missing_and_suspended_children(dbos: DBOS) -> None:
    db = dbos._sys_db
    with patch.object(
        db,
        "get_workflow_status_values",
        side_effect=[
            {"done": "SUCCESS", "held": "SUSPENDED", "cancelled": "CANCELLED"},
            {"held": "ERROR", "late": "DELAYED"},
            {"late": "SUCCESS"},
        ],
    ) as read:
        db.await_all_workflow_ids(["done", "held", "late", "cancelled"], 0.001, None)
        assert [call.args[0] for call in read.call_args_list] == [
            ["done", "held", "late", "cancelled"],
            ["held", "late"],
            ["late"],
        ]

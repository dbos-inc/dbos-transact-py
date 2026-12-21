import asyncio
import concurrent.futures
import contextlib
import functools
import gc
import inspect
import itertools
import logging
import threading
import time
import uuid
from pathlib import Path
from typing import Any, AsyncGenerator, Callable, Dict, List, Optional, Tuple, cast

import pytest
import sqlalchemy as sa

# Public API
from dbos import (
    DBOS,
    DBOSConfig,
    SendMessage,
    SetWorkflowID,
    SetWorkflowTimeout,
    WorkflowHandleAsync,
)
from dbos._context import (
    assert_current_dbos_context,
    get_local_dbos_context,
    get_workflow_start_options,
)
from dbos._dbos import WorkflowHandle
from dbos._error import (
    DBOSAwaitedWorkflowCancelledError,
    DBOSException,
    DBOSPatchNondeterminismError,
)
from dbos._event_loop import BackgroundEventLoop
from dbos._schemas.system_database import SystemSchema
from tests.conftest import retry_until_success, writing_as_owner


@pytest.mark.asyncio
async def test_async_workflow(dbos: DBOS) -> None:
    other_step_counter: int = 0
    wf_counter: int = 0
    step_counter: int = 0

    @DBOS.workflow()
    async def test_workflow(var1: str, var2: str) -> str:
        nonlocal wf_counter
        wf_counter += 1
        res1 = await asyncio.to_thread(test_other_step, var1)
        res2 = await test_step(var2)
        DBOS.logger.info("I'm test_workflow")
        return res1 + res2

    @DBOS.step()
    async def test_step(var: str) -> str:
        nonlocal step_counter
        step_counter += 1
        DBOS.logger.info("I'm test_step")
        return var + f"step{step_counter}"

    @DBOS.step()
    def test_other_step(var: str) -> str:
        nonlocal other_step_counter
        other_step_counter += 1
        DBOS.logger.info("I'm test_other_step")
        return var + f"other{other_step_counter}1"

    wfuuid = f"test_async_workflow-{time.time_ns()}"
    with SetWorkflowID(wfuuid):
        result = await test_workflow("alice", "bob")
        assert result == "aliceother11bobstep1"

    with SetWorkflowID(wfuuid):
        result = await test_workflow("alice", "bob")
        assert result == "aliceother11bobstep1"

    assert wf_counter == 1  # Completed replay does not re-run the body (#762)
    assert step_counter == 1
    assert other_step_counter == 1

    # Test DBOS.start_workflow_async
    handle = await DBOS.start_workflow_async(test_workflow, "alice", "bob")
    assert (await handle.get_result()) == "aliceother21bobstep2"

    # Test DBOS.start_workflow. Not recommended for async workflows,
    # but needed for backwards compatibility.
    def fn() -> None:
        sync_handle = DBOS.start_workflow(test_workflow, "alice", "bob")
        assert sync_handle.get_result() == "aliceother31bobstep3"  # type: ignore

    await asyncio.to_thread(fn)

    # Test DBOS.start_workflow_async on steps
    handle = await DBOS.start_workflow_async(test_step, "alice")
    assert (await handle.get_result()) == "alicestep4"


@pytest.mark.asyncio
async def test_async_step(dbos: DBOS) -> None:
    other_step_counter: int = 0
    wf_counter: int = 0
    step_counter: int = 0

    @DBOS.workflow()
    async def test_workflow(var1: str, var2: str) -> str:
        nonlocal wf_counter
        wf_counter += 1
        res1 = await asyncio.to_thread(test_other_step, var1)
        res2 = await test_step(var2)
        DBOS.logger.info("I'm test_workflow")
        return res1 + res2

    @DBOS.step()
    async def test_step(var: str) -> str:
        await asyncio.sleep(0.1)
        nonlocal step_counter
        step_counter += 1
        DBOS.logger.info("I'm test_step")
        return var + f"step{step_counter}"

    @DBOS.step()
    def test_other_step(var: str) -> str:
        nonlocal other_step_counter
        other_step_counter += 1
        DBOS.logger.info("I'm test_other_step")
        return var + f"other{other_step_counter}1"

    wfuuid = f"test_async_step-{time.time_ns()}"
    with SetWorkflowID(wfuuid):
        result = await test_workflow("alice", "bob")
        assert result == "aliceother11bobstep1"

    with SetWorkflowID(wfuuid):
        result = await test_workflow("alice", "bob")
        assert result == "aliceother11bobstep1"

    assert wf_counter == 1  # Completed replay does not re-run the body (#762)
    assert step_counter == 1
    assert other_step_counter == 1


@pytest.mark.asyncio
async def test_async_completed_replay_no_hook_rerun(dbos: DBOS) -> None:
    # A completed async workflow returns its recorded result without re-running its body or wrapping decorators (#762).
    hook_counter: int = 0
    body_counter: int = 0
    step_counter: int = 0

    def app_hook(func: Any) -> Any:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            nonlocal hook_counter
            hook_counter += 1
            return await func(*args, **kwargs)

        return wrapper

    @DBOS.step()
    async def test_step(var: str) -> str:
        nonlocal step_counter
        step_counter += 1
        return var + ":step"

    @DBOS.workflow()
    @app_hook
    async def test_workflow(var: str) -> str:
        nonlocal body_counter
        body_counter += 1
        return await test_step(var)

    wfuuid = f"test_async_completed_replay-{time.time_ns()}"
    with SetWorkflowID(wfuuid):
        assert await test_workflow("direct") == "direct:step"
    assert (hook_counter, body_counter, step_counter) == (1, 1, 1)

    # Completed replay: the stored result is returned, nothing is re-executed.
    with SetWorkflowID(wfuuid):
        assert await test_workflow("mutated") == "direct:step"
    assert (hook_counter, body_counter, step_counter) == (1, 1, 1)


@pytest.mark.asyncio
async def test_send_recv_async(dbos: DBOS) -> None:
    send_counter: int = 0
    recv_counter: int = 0

    @DBOS.workflow()
    async def test_send_workflow(dest_uuid: str, topic: str) -> str:
        await dbos.send_async(dest_uuid, "test1")
        await dbos.send_async(dest_uuid, "test2", topic=topic)
        await dbos.send_async(dest_uuid, "test3")
        nonlocal send_counter
        send_counter += 1
        return dest_uuid

    @DBOS.workflow()
    async def test_recv_workflow(topic: str) -> str:
        msg1 = await dbos.recv_async(topic, timeout_seconds=10)
        msg2 = await dbos.recv_async(timeout_seconds=10)
        msg3 = await dbos.recv_async(timeout_seconds=10)
        nonlocal recv_counter
        recv_counter += 1
        return "-".join([str(msg1), str(msg2), str(msg3)])

    @DBOS.workflow()
    async def test_recv_timeout(timeout_seconds: float) -> None:
        msg = await dbos.recv_async(timeout_seconds=timeout_seconds)
        assert msg is None

    @DBOS.workflow()
    async def test_send_none(dest_uuid: str) -> None:
        await dbos.send_async(dest_uuid, None)

    dest_uuid = str(uuid.uuid4())

    # Send to non-existent uuid should fail
    with pytest.raises(Exception) as exc_info:
        await test_send_workflow(dest_uuid, "testtopic")
    assert (
        f"DBOS Error 5: Non-existent `send` destination workflow ID: {dest_uuid}"
        in str(exc_info.value)
    )

    with SetWorkflowID(dest_uuid):
        handle = await dbos.start_workflow_async(test_recv_workflow, "testtopic")
        assert handle.get_workflow_id() == dest_uuid

    send_uuid = str(uuid.uuid4())
    with SetWorkflowID(send_uuid):
        res = await test_send_workflow(handle.get_workflow_id(), "testtopic")
        assert res == dest_uuid
    begin_time = time.time()
    assert (await handle.get_result()) == "test2-test1-test3"
    duration = time.time() - begin_time
    assert duration < 9.0

    # Test send 'None'
    none_uuid = str(uuid.uuid4())
    none_handle = None
    with SetWorkflowID(none_uuid):
        none_handle = await dbos.start_workflow_async(test_recv_timeout, 10.0)
    await test_send_none(none_uuid)
    begin_time = time.time()
    result = await none_handle.get_result()  # type: ignore
    assert result is None
    duration = time.time() - begin_time
    assert duration < 9.0

    timeout_uuid = str(uuid.uuid4())
    with SetWorkflowID(timeout_uuid):
        begin_time = time.time()
        await test_recv_timeout(1.0)
        duration = time.time() - begin_time
        assert duration > 0.7

    # Test OAOO: re-invoking a completed workflow returns the recorded result without re-running the body (#762)
    with SetWorkflowID(send_uuid):
        res = await test_send_workflow(handle.get_workflow_id(), "testtopic")
        assert res == dest_uuid
        assert send_counter == 1

    with SetWorkflowID(dest_uuid):
        begin_time = time.time()
        res = await test_recv_workflow("testtopic")
        duration = time.time() - begin_time
        assert duration < 3.0
        assert res == "test2-test1-test3"
        assert recv_counter == 1  # Completed replay does not re-run the body (#762)

    with SetWorkflowID(timeout_uuid):
        begin_time = time.time()
        await test_recv_timeout(1.0)
        duration = time.time() - begin_time
        assert duration < 0.9

    # Test recv outside of a workflow
    with pytest.raises(Exception) as exc_info:
        await dbos.recv_async("test1")
    assert "recv() must be called from within a workflow" in str(exc_info.value)


@pytest.mark.asyncio
async def test_recv_async_cancelled_during_setup(dbos: DBOS) -> None:
    """Cancelling recv_async while its setup phase runs in a worker thread
    must not leave a notifications_map registration behind, and cleanup must
    complete synchronously before CancelledError propagates."""

    @DBOS.workflow()
    async def noop_workflow() -> None:
        return None

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        await noop_workflow()

    sys_db = dbos._sys_db
    topic = "cancel_topic"
    payload = f"{wfid}::{topic}"

    in_setup = threading.Event()
    release_setup = threading.Event()
    original_recv_check = sys_db.recv_check

    # recv_setup calls recv_check after registering in notifications_map,
    # so blocking here holds the setup thread mid-registration.
    def blocking_recv_check(*args: Any, **kwargs: Any) -> None:
        in_setup.set()
        assert release_setup.wait(timeout=10)
        original_recv_check(*args, **kwargs)

    sys_db.recv_check = blocking_recv_check  # type: ignore[method-assign]
    with writing_as_owner(sys_db, wfid):
        try:
            recv_task = asyncio.create_task(
                sys_db.recv_async(wfid, 100, 101, topic, timeout_seconds=10)
            )
            assert await asyncio.to_thread(in_setup.wait, 10)
            # Cancel while the thread is mid-registration, then let it finish so
            # the cancellation's synchronous cleanup can run to completion.
            recv_task.cancel()
            release_setup.set()
            with pytest.raises(asyncio.CancelledError):
                await recv_task
            # Cleanup finished before CancelledError propagated.
            assert sys_db.notifications_map.get(payload) is None
        finally:
            sys_db.recv_check = original_recv_check  # type: ignore[method-assign]

        # A later recv on the same workflow and topic still works and cleans up.
        message = await sys_db.recv_async(wfid, 102, 103, topic, timeout_seconds=0.1)
        assert message is None
        assert sys_db.notifications_map.get(payload) is None


@pytest.mark.asyncio
async def test_get_event_async_cancelled_during_setup(dbos: DBOS) -> None:
    """Cancelling get_event_async while its setup phase runs in a worker
    thread must not leave a workflow_events_map registration behind, and
    cleanup must complete synchronously before CancelledError propagates."""

    @DBOS.workflow()
    async def noop_workflow() -> None:
        return None

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        await noop_workflow()

    sys_db = dbos._sys_db
    key = "cancel_key"
    payload = f"{wfid}::{key}"

    in_setup = threading.Event()
    release_setup = threading.Event()
    original_get_event_check = sys_db.get_event_check

    def blocking_get_event_check(*args: Any, **kwargs: Any) -> None:
        in_setup.set()
        assert release_setup.wait(timeout=10)
        original_get_event_check(*args, **kwargs)

    sys_db.get_event_check = blocking_get_event_check  # type: ignore[method-assign]
    try:
        get_event_task = asyncio.create_task(
            sys_db.get_event_async(wfid, key, timeout_seconds=10)
        )
        assert await asyncio.to_thread(in_setup.wait, 10)
        get_event_task.cancel()
        release_setup.set()
        with pytest.raises(asyncio.CancelledError):
            await get_event_task
        assert sys_db.workflow_events_map.get(payload) is None
    finally:
        sys_db.get_event_check = original_get_event_check  # type: ignore[method-assign]


@pytest.mark.asyncio
@pytest.mark.parametrize("wait_op", ["get_event", "recv"])
async def test_async_wait_does_not_recheck_past_its_deadline(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, wait_op: str
) -> None:
    """A timed-out recv/get_event must not re-check the database once its deadline has
    passed. The consume phase reads unconditionally, so a re-check at the deadline only
    burns a poll-limited query whose result is discarded -- and under fan-out those
    queries serialize behind the limiter and push the wait well past its own timeout.

    The recheck interval is set above the timeout, as when a notification listener is
    running, so the only re-check that may fire is the one in the setup phase.
    """

    @DBOS.workflow()
    async def noop_workflow() -> None:
        return None

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        await noop_workflow()

    sys_db = dbos._sys_db
    monkeypatch.setattr(sys_db, "_event_recheck_interval", lambda: 60.0)

    check_name = f"{wait_op}_check"
    original_check = getattr(sys_db, check_name)
    calls = []

    def counting_check(*args: Any, **kwargs: Any) -> None:
        calls.append(time.time())
        original_check(*args, **kwargs)

    monkeypatch.setattr(sys_db, check_name, counting_check)

    timeout = 1.0
    # recv records its step, so it runs as the workflow's owner.
    owner = (
        writing_as_owner(sys_db, wfid)
        if wait_op == "recv"
        else contextlib.nullcontext()
    )
    with owner:
        start = time.time()
        if wait_op == "get_event":
            assert await sys_db.get_event_async(wfid, "k", timeout) is None
        else:
            assert await sys_db.recv_async(wfid, 100, 101, "topic", timeout) is None
    deadline = start + timeout

    late = [c for c in calls if c > deadline]
    assert not late, f"{check_name} re-checked {len(late)} time(s) past the deadline"
    # Only the setup check; the wait itself adds none at this recheck interval.
    assert len(calls) == 1, f"{check_name} called {len(calls)} times, expected 1"


@pytest.mark.asyncio
async def test_send_bulk_async(dbos: DBOS) -> None:
    @DBOS.workflow()
    async def recv_two() -> str:
        msg1 = await dbos.recv_async(timeout_seconds=10)
        msg2 = await dbos.recv_async(timeout_seconds=10)
        return f"{msg1}-{msg2}"

    # Bulk send from outside a workflow.
    dest_uuid = str(uuid.uuid4())
    with SetWorkflowID(dest_uuid):
        handle = await dbos.start_workflow_async(recv_two)

    await DBOS.send_bulk_async(
        [
            SendMessage(dest_uuid, "a"),
            SendMessage(dest_uuid, "b"),
        ]
    )
    assert (await handle.get_result()) == "a-b"

    # Bulk send from within a workflow, recorded as a single step.
    dest_uuid2 = str(uuid.uuid4())
    with SetWorkflowID(dest_uuid2):
        handle2 = await dbos.start_workflow_async(recv_two)

    @DBOS.workflow()
    async def send_bulk_wf(dest: str) -> None:
        await DBOS.send_bulk_async(
            [
                SendMessage(dest, "c"),
                SendMessage(dest, "d"),
            ]
        )

    await send_bulk_wf(dest_uuid2)
    assert (await handle2.get_result()) == "c-d"


@pytest.mark.asyncio
async def test_set_get_events(dbos: DBOS) -> None:
    @DBOS.workflow()
    async def test_setevent_workflow() -> None:
        await dbos.set_event_async("key1", "value1")
        await dbos.set_event_async("key2", "value2")
        await dbos.set_event_async("key3", None)

    getevent_counter = 0

    @DBOS.workflow()
    async def test_getevent_workflow(
        target_uuid: str, key: str, timeout_seconds: float = 10
    ) -> Optional[str]:
        nonlocal getevent_counter
        getevent_counter += 1
        msg = await dbos.get_event_async(target_uuid, key, timeout_seconds)
        return str(msg) if msg is not None else None

    wfuuid = str(uuid.uuid4())
    with SetWorkflowID(wfuuid):
        await test_setevent_workflow()
    with SetWorkflowID(wfuuid):
        await test_setevent_workflow()

    value1 = await test_getevent_workflow(wfuuid, "key1")
    assert value1 == "value1"

    value2 = await test_getevent_workflow(wfuuid, "key2")
    assert value2 == "value2"

    # Run getEvent outside of a workflow
    value1 = await dbos.get_event_async(wfuuid, "key1")
    assert value1 == "value1"

    value2 = await dbos.get_event_async(wfuuid, "key2")
    assert value2 == "value2"

    begin_time = time.time()
    value3 = await test_getevent_workflow(wfuuid, "key3")
    assert value3 is None
    duration = time.time() - begin_time
    assert duration < 1  # None is from the event not from the timeout

    # Test OAOO
    timeout_uuid = str(uuid.uuid4())
    with SetWorkflowID(timeout_uuid):
        begin_time = time.time()
        res = await test_getevent_workflow("non-existent-uuid", "key1", 1.0)
        duration = time.time() - begin_time
        assert duration > 0.7
        assert res is None

    calls_before_replay = getevent_counter
    with SetWorkflowID(timeout_uuid):
        res = await test_getevent_workflow("non-existent-uuid", "key1", 1.0)
        assert res is None
    # Completed replay returns the recorded result without re-running the wait.
    assert getevent_counter == calls_before_replay

    # No OAOO for getEvent outside of a workflow
    begin_time = time.time()
    res = await dbos.get_event_async("non-existent-uuid", "key1", 1.0)
    duration = time.time() - begin_time
    assert duration > 0.7
    assert res is None

    begin_time = time.time()
    res = await dbos.get_event_async("non-existent-uuid", "key1", 1.0)
    duration = time.time() - begin_time
    assert duration > 0.7
    assert res is None

    # Test setEvent outside of a workflow
    with pytest.raises(Exception) as exc_info:
        await dbos.set_event_async("key1", "value1")
    assert "set_event() must be called from within a workflow" in str(exc_info.value)


@pytest.mark.asyncio
async def test_sleep(dbos: DBOS) -> None:
    sleep_counter = 0

    @DBOS.workflow()
    async def test_sleep_workflow(secs: float) -> str:
        nonlocal sleep_counter
        sleep_counter += 1
        await dbos.sleep_async(secs)
        workflow_id = DBOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    start_time = time.time()
    sleep_uuid = await test_sleep_workflow(1.5)
    assert time.time() - start_time > 1.4

    # Test sleep OAOO, skip sleep
    with SetWorkflowID(sleep_uuid):
        assert (await test_sleep_workflow(1.5)) == sleep_uuid
    # Completed replay returns the recorded result without re-running the sleep.
    assert sleep_counter == 1


@pytest.mark.asyncio
async def test_start_workflow_async(dbos: DBOS) -> None:
    wf_counter: int = 0
    step_counter: int = 0
    wfuuid = f"test_start_workflow_async-{time.time_ns()}"
    wf_el_id: int = 0
    step_el_id: int = 0

    @DBOS.workflow()
    async def test_workflow(var1: str, var2: str) -> str:
        nonlocal wf_el_id
        wf_el_id = id(asyncio.get_running_loop())
        nonlocal wf_counter
        wf_counter += 1
        res2 = await test_step(var2)
        DBOS.logger.info("I'm test_workflow")
        return var1 + res2

    @DBOS.step()
    async def test_step(var: str) -> str:
        nonlocal step_el_id
        step_el_id = id(asyncio.get_running_loop())
        nonlocal step_counter
        step_counter += 1
        DBOS.logger.info("I'm test_step")
        return var + f"step{step_counter}"

    with SetWorkflowID(wfuuid):
        handle = await DBOS.start_workflow_async(test_workflow, "alice", "bob")

    assert handle.get_workflow_id() == wfuuid
    result = await handle.get_result()
    assert result == "alicebobstep1"

    with SetWorkflowID(wfuuid):
        handle = await DBOS.start_workflow_async(test_workflow, "alice", "bob")

    assert handle.get_workflow_id() == wfuuid
    result = cast(str, await DBOS.get_result_async(wfuuid))
    assert result == "alicebobstep1"

    assert wf_counter == 1
    assert step_counter == 1
    assert wf_el_id == id(asyncio.get_running_loop())
    assert step_el_id == id(asyncio.get_running_loop())


@pytest.mark.asyncio
async def test_retrieve_workflow_async(dbos: DBOS) -> None:
    wfuuid = f"test_retrieve_workflow_async-{time.time_ns()}"

    @DBOS.workflow()
    async def test_workflow(var1: str, var2: str) -> str:
        var1 = await test_step(var1)
        await DBOS.sleep_async(5)
        return var1 + var2

    @DBOS.step()
    async def test_step(var: str) -> str:
        return var + "d"

    with SetWorkflowID(wfuuid):
        await DBOS.start_workflow_async(test_workflow, "alice", "bob")

    handle: WorkflowHandleAsync[str] = await DBOS.retrieve_workflow_async(wfuuid)
    assert handle.get_workflow_id() == wfuuid
    result = await handle.get_result()
    assert result == "alicedbob"
    wfstatus = await handle.get_status()
    assert wfstatus.status == "SUCCESS"
    assert wfstatus.workflow_id == wfuuid


@pytest.mark.asyncio
@pytest.mark.parametrize("waiter_timeout", [False, True], ids=["cancel", "timeout"])
@pytest.mark.parametrize("workflow_fails", [False, True], ids=["success", "error"])
async def test_result_waiter_cancellation_isolated(
    dbos: DBOS, waiter_timeout: bool, workflow_fails: bool
) -> None:
    """Cancelling one result waiter must not poison a shared workflow handle."""
    started = asyncio.Event()
    release = asyncio.Event()
    executions = 0

    @DBOS.workflow()
    async def workflow() -> str:
        nonlocal executions
        executions += 1
        started.set()
        await release.wait()
        if workflow_fails:
            raise ValueError("workflow failed")
        return "completed"

    handle = await DBOS.start_workflow_async(workflow)
    await asyncio.wait_for(started.wait(), timeout=5)
    waiting = asyncio.Event()

    async def wait_for_result() -> str:
        waiting.set()
        return await handle.get_result()

    other_waiter = asyncio.create_task(wait_for_result())
    await asyncio.wait_for(waiting.wait(), timeout=5)
    try:
        if waiter_timeout:
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(handle.get_result(), timeout=0.01)
        else:
            waiting.clear()
            cancelled_waiter = asyncio.create_task(wait_for_result())
            await asyncio.wait_for(waiting.wait(), timeout=5)
            cancelled_waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancelled_waiter

        assert not other_waiter.done()
        release.set()
        if workflow_fails:
            with pytest.raises(ValueError, match="workflow failed"):
                await asyncio.wait_for(other_waiter, timeout=5)
            with pytest.raises(ValueError, match="workflow failed"):
                await handle.get_result()
        else:
            assert await asyncio.wait_for(other_waiter, timeout=5) == "completed"
            assert await handle.get_result() == "completed"

        assert executions == 1
        status = await handle.get_status()
        assert status.status == ("ERROR" if workflow_fails else "SUCCESS")
    finally:
        release.set()
        await asyncio.gather(other_waiter, return_exceptions=True)
        # A cancelled handle must not leave its underlying workflow running at teardown.
        stored: WorkflowHandleAsync[str] = await DBOS.retrieve_workflow_async(
            handle.get_workflow_id()
        )
        await asyncio.gather(stored.get_result(), return_exceptions=True)


def test_unawaited_workflow(dbos: DBOS) -> None:
    input = 5
    child_id = str(uuid.uuid4())
    DBOS.register_queue("test_queue")

    @DBOS.workflow()
    async def child_workflow(x: int) -> int:
        await asyncio.sleep(0.1)
        return x

    @DBOS.workflow()
    async def parent_workflow(x: int) -> None:
        with SetWorkflowID(child_id):
            await DBOS.start_workflow_async(child_workflow, x)

    assert (
        DBOS.enqueue_workflow("test_queue", parent_workflow, input).get_result() is None
    )
    handle: WorkflowHandle[int] = DBOS.retrieve_workflow(
        child_id, existing_workflow=False
    )
    assert handle.get_result() == 5


def test_unawaited_workflow_exception(dbos: DBOS) -> None:
    child_id = str(uuid.uuid4())
    DBOS.register_queue("test_queue")

    @DBOS.workflow()
    async def child_workflow(s: str) -> int:
        await asyncio.sleep(0.1)
        raise Exception(s)

    @DBOS.workflow()
    async def parent_workflow(s: str) -> None:
        with SetWorkflowID(child_id):
            await DBOS.start_workflow_async(child_workflow, s)

    # Verify the unawaited child properly throws an exception
    input = "alice"
    assert (
        DBOS.enqueue_workflow("test_queue", parent_workflow, input).get_result() is None
    )
    handle: WorkflowHandle[int] = DBOS.retrieve_workflow(
        child_id, existing_workflow=False
    )
    with pytest.raises(Exception) as exc_info:
        handle.get_result()
    assert input in str(exc_info.value)

    # Verify it works if run again
    input = "bob"
    child_id = str(uuid.uuid4())
    assert (
        DBOS.enqueue_workflow("test_queue", parent_workflow, input).get_result() is None
    )
    handle = DBOS.retrieve_workflow(child_id, existing_workflow=False)
    with pytest.raises(Exception) as exc_info:
        handle.get_result()
    assert input in str(exc_info.value)


@pytest.mark.asyncio
async def test_workflow_timeout_async(dbos: DBOS) -> None:

    @DBOS.workflow()
    async def blocked_workflow() -> None:
        assert get_workflow_start_options().workflow_timeout_ms is None
        while True:
            await DBOS.sleep_async(0.1)

    with SetWorkflowTimeout(0.1):
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            await blocked_workflow()
        handle = await DBOS.start_workflow_async(blocked_workflow)
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            await handle.get_result()

    @DBOS.workflow()
    async def parent_workflow_with_timeout() -> None:
        assert assert_current_dbos_context().workflow_deadline_epoch_ms is None
        with SetWorkflowTimeout(0.1):
            with pytest.raises(DBOSAwaitedWorkflowCancelledError):
                await blocked_workflow()
            handle = await DBOS.start_workflow_async(blocked_workflow)
            with pytest.raises(DBOSAwaitedWorkflowCancelledError):
                await handle.get_result()
        assert assert_current_dbos_context().workflow_deadline_epoch_ms is None

    # Verify if a parent calls a blocked workflow with a timeout, the child is cancelled
    await parent_workflow_with_timeout()

    start_child, direct_child = str(uuid.uuid4()), str(uuid.uuid4())

    @DBOS.workflow()
    async def parent_workflow() -> None:
        assert get_workflow_start_options().workflow_timeout_ms is None
        assert assert_current_dbos_context().workflow_deadline_epoch_ms is not None
        with SetWorkflowID(start_child):
            await DBOS.start_workflow_async(blocked_workflow)
        with SetWorkflowID(direct_child):
            await blocked_workflow()

    # Verify if a parent called with a timeout calls a blocked child
    # the deadline propagates and the children are also cancelled.
    with SetWorkflowTimeout(1.0):
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            await parent_workflow()

    with pytest.raises(Exception) as exc_info:
        await (await DBOS.retrieve_workflow_async(start_child)).get_result()
    assert "was cancelled" in str(exc_info.value)

    with pytest.raises(Exception) as exc_info:
        await (await DBOS.retrieve_workflow_async(direct_child)).get_result()
    assert "was cancelled" in str(exc_info.value)


@pytest.mark.asyncio
async def test_max_parallel_workflows(dbos: DBOS) -> None:
    await DBOS.register_queue_async("parallel_queue")

    @DBOS.workflow()
    async def test_workflow(i: int) -> int:
        await DBOS.sleep_async(5)
        return i

    begin_time = time.time()

    tasks: List[WorkflowHandleAsync[int]] = []
    for i in range(50):
        tasks.append(await DBOS.start_workflow_async(test_workflow, i))

    # Wait for all tasks to complete
    for i in range(50):
        assert (await tasks[i].get_result()) == i, f"Task {i} should return {i}"

    # The workflows sleep 5s each, so anything well under the 250s serial
    # time proves they ran in parallel; the margin absorbs slow CI runners.
    end_time = time.time()
    assert (
        end_time - begin_time < 30
    ), "All tasks should complete in less than 30 seconds"

    # Test enqueues
    begin_time = time.time()
    tasks = []

    for i in range(50):
        tasks.append(
            await DBOS.enqueue_workflow_async("parallel_queue", test_workflow, i)
        )

    # Wait for all tasks to complete
    for i in range(50):
        assert (await tasks[i].get_result()) == i, f"Task {i} should return {i}"

    end_time = time.time()
    assert (
        end_time - begin_time < 30
    ), "All enqueued tasks should complete in less than 30 seconds"


@pytest.mark.asyncio
async def test_main_loop(dbos: DBOS, config: DBOSConfig) -> None:
    DBOS.destroy(destroy_registry=True)
    dbos = DBOS(config=config)
    DBOS.launch()

    await DBOS.register_queue_async("queue")

    @DBOS.workflow()
    async def test_workflow() -> int:
        await DBOS.sleep_async(0.1)
        return id(asyncio.get_running_loop())

    # Verify the enqueued task is submitted into the main event loop
    handle = await DBOS.enqueue_workflow_async("queue", test_workflow)
    assert await handle.get_result() == id(asyncio.get_running_loop())


@pytest.mark.asyncio
async def test_workflow_with_task_cancellation(dbos: DBOS) -> None:
    @DBOS.workflow()
    async def test_workflow(duration: float) -> str:
        await DBOS.sleep_async(duration)
        return "completed"

    # Run the workflow in an asyncio task
    wfid = str(uuid.uuid4())
    event = asyncio.Event()

    async def run_workflow_task() -> str:
        with SetWorkflowID(wfid):
            handle = await DBOS.start_workflow_async(test_workflow, 1.0)
        event.set()
        return await handle.get_result()

    task = asyncio.create_task(run_workflow_task())

    # Wait for the workflow to start
    await event.wait()

    # Cancel the task
    task.cancel()

    # Verify the task was cancelled
    with pytest.raises(asyncio.CancelledError):
        await task

    # Verify the workflow completes despite the task cancellation
    handle: WorkflowHandleAsync[str] = await DBOS.retrieve_workflow_async(wfid)
    assert await handle.get_result() == "completed"


@pytest.mark.asyncio
async def test_get_events_async(dbos: DBOS) -> None:
    """Test the async version of get_events function that retrieves all events for a workflow."""

    @DBOS.workflow()
    async def async_events_workflow() -> str:
        # Set multiple events using async methods
        await DBOS.set_event_async("event1", "value1")
        await DBOS.set_event_async("event2", {"nested": "data", "count": 42})
        await DBOS.set_event_async("event3", [1, 2, 3, 4, 5])
        return "completed"

    # Execute the workflow
    handle = await DBOS.start_workflow_async(async_events_workflow)
    result = await handle.get_result()
    assert result == "completed"

    # Get all events for the workflow using async method
    events = await DBOS.get_all_events_async(handle.workflow_id)

    # Verify all events are present with correct values
    assert len(events) == 3
    assert events["event1"] == "value1"
    assert events["event2"] == {"nested": "data", "count": 42}
    assert events["event3"] == [1, 2, 3, 4, 5]

    # Test with a workflow that has no events
    @DBOS.workflow()
    async def no_events_workflow() -> str:
        await DBOS.sleep_async(0.01)
        return "no events"

    handle2 = await DBOS.start_workflow_async(no_events_workflow)
    await handle2.get_result()

    # Should return empty dict for workflow with no events
    events2 = await DBOS.get_all_events_async(handle2.workflow_id)
    assert events2 == {}


@pytest.mark.asyncio
async def test_child_workflow_async(dbos: DBOS) -> None:
    @DBOS.workflow()
    async def child_workflow(var: str) -> str:
        return var + "_child"

    @DBOS.workflow()
    async def parent_workflow() -> tuple[str, str, str]:
        parent_id = DBOS.workflow_id
        assert parent_id is not None
        result = await child_workflow("test")
        child_handle = await dbos.start_workflow_async(child_workflow, "async")
        child_result = await child_handle.get_result()
        return parent_id, child_handle.workflow_id, result + child_result

    # Run the parent workflow and get its ID
    handle = await dbos.start_workflow_async(parent_workflow)
    parent_id, async_child_id, result = await handle.get_result()

    assert result == "test_childasync_child"

    # Verify parent workflow has no parent
    parent_status = await DBOS.get_workflow_status_async(parent_id)
    assert parent_status is not None
    assert parent_status.parent_workflow_id is None

    # The synchronous child workflow ID follows the pattern: parent_id-function_id
    sync_child_id = f"{parent_id}-1"
    sync_child_status = await DBOS.get_workflow_status_async(sync_child_id)
    assert sync_child_status is not None
    assert sync_child_status.parent_workflow_id == parent_id

    # The async child workflow should also have the parent ID set
    async_child_status = await DBOS.get_workflow_status_async(async_child_id)
    assert async_child_status is not None
    assert async_child_status.parent_workflow_id == parent_id


@pytest.mark.asyncio
async def test_asyncio_wait(dbos: DBOS) -> None:
    step_counter: int = 0
    gate = asyncio.Event()

    @DBOS.step()
    async def fast_step(val: str) -> str:
        nonlocal step_counter
        step_counter += 1
        return val + "_done"

    @DBOS.step()
    async def slow_step(val: str) -> str:
        nonlocal step_counter
        step_counter += 1
        await gate.wait()
        return val + "_done"

    @DBOS.workflow()
    async def wait_workflow() -> None:
        done, pending = await DBOS.asyncio_wait(
            [fast_step("fast"), slow_step("slow")],
            return_when=asyncio.FIRST_COMPLETED,
        )

        assert len(done) == 1
        assert len(pending) == 1
        assert [t.result() for t in done] == ["fast_done"]

        # Let the slow step finish and wait for it
        gate.set()
        done2, pending2 = await DBOS.asyncio_wait(list(pending))
        assert len(done2) == 1
        assert len(pending2) == 0
        assert [t.result() for t in done2] == ["slow_done"]

    handle = await DBOS.start_workflow_async(wait_workflow)
    await handle.get_result()
    assert step_counter == 2

    # Verify recorded steps
    steps = await DBOS.list_workflow_steps_async(handle.workflow_id)
    assert len(steps) == 4
    # Step 1: first asyncio_wait snapshots its context before the tasks run.
    # Recorded done indices [0] means the first future (fast_step) completed.
    assert steps[0]["function_id"] == 1
    assert steps[0]["function_name"] == "DBOS.asyncio_wait"
    assert steps[0]["output"] == [0]
    # Steps 2 & 3: the step coroutines execute inside the asyncio tasks
    assert steps[1]["function_id"] == 2
    assert steps[1]["function_name"] == fast_step.__qualname__
    assert steps[1]["output"] == "fast_done"
    assert steps[2]["function_id"] == 3
    assert steps[2]["function_name"] == slow_step.__qualname__
    assert steps[2]["output"] == "slow_done"
    # Step 4: second asyncio_wait on the pending set
    assert steps[3]["function_id"] == 4
    assert steps[3]["function_name"] == "DBOS.asyncio_wait"
    assert steps[3]["output"] == [0]

    # Fork from a high step to replay everything from DB (OAOO)
    forked = await DBOS.fork_workflow_async(handle.workflow_id, 100)
    await forked.get_result()
    assert step_counter == 2


@pytest.mark.asyncio
async def test_asyncio_wait_all_completed(dbos: DBOS) -> None:
    step_counter: int = 0

    @DBOS.step()
    async def my_step(val: str) -> str:
        nonlocal step_counter
        step_counter += 1
        return val

    @DBOS.workflow()
    async def wait_all_workflow() -> None:
        done, pending = await DBOS.asyncio_wait(
            [my_step("a"), my_step("b")], return_when=asyncio.ALL_COMPLETED
        )

        assert len(done) == 2
        assert len(pending) == 0
        assert sorted([t.result() for t in done]) == ["a", "b"]

    handle = await DBOS.start_workflow_async(wait_all_workflow)
    await handle.get_result()
    assert step_counter == 2

    # Fork from a high step to replay everything from DB (OAOO)
    forked = await DBOS.fork_workflow_async(handle.workflow_id, 100)
    await forked.get_result()
    assert step_counter == 2


@pytest.mark.asyncio
async def test_asyncio_wait_first_exception(dbos: DBOS) -> None:
    step_counter: int = 0
    gate = asyncio.Event()

    @DBOS.step()
    async def error_step() -> str:
        nonlocal step_counter
        step_counter += 1
        raise ValueError("boom")

    @DBOS.step()
    async def slow_step(val: str) -> str:
        nonlocal step_counter
        step_counter += 1
        await gate.wait()
        return val

    @DBOS.workflow()
    async def wait_exception_workflow() -> None:
        done, pending = await DBOS.asyncio_wait(
            [error_step(), slow_step("ok")],
            return_when=asyncio.FIRST_EXCEPTION,
        )

        assert len(done) == 1
        assert len(pending) == 1
        task = next(iter(done))
        assert isinstance(task.exception(), ValueError)
        assert "boom" in str(task.exception())

        # Let the slow step finish and wait for it
        gate.set()
        done2, pending2 = await DBOS.asyncio_wait(list(pending))
        assert len(done2) == 1
        assert len(pending2) == 0
        assert next(iter(done2)).result() == "ok"

    handle = await DBOS.start_workflow_async(wait_exception_workflow)
    await handle.get_result()
    assert step_counter == 2

    # Fork from a high step to replay everything from DB (OAOO)
    forked = await DBOS.fork_workflow_async(handle.workflow_id, 100)
    await forked.get_result()
    assert step_counter == 2


@pytest.mark.asyncio
async def test_asyncio_wait_timeout(dbos: DBOS) -> None:
    step_counter: int = 0
    gate = asyncio.Event()

    @DBOS.step()
    async def blocked_step(val: str) -> str:
        nonlocal step_counter
        step_counter += 1
        await gate.wait()
        return val

    @DBOS.workflow()
    async def wait_timeout_workflow() -> None:
        done, pending = await DBOS.asyncio_wait(
            [blocked_step("a"), blocked_step("b")],
            timeout=0.1,
        )

        # Both should still be pending after timeout
        assert len(done) == 0
        assert len(pending) == 2

        # Unblock and wait for all
        gate.set()
        done2, pending2 = await DBOS.asyncio_wait(list(pending))
        assert len(done2) == 2
        assert len(pending2) == 0
        assert sorted([t.result() for t in done2]) == ["a", "b"]

    handle = await DBOS.start_workflow_async(wait_timeout_workflow)
    await handle.get_result()
    assert step_counter == 2

    # Fork from a high step to replay everything from DB (OAOO)
    forked = await DBOS.fork_workflow_async(handle.workflow_id, 100)
    await forked.get_result()
    assert step_counter == 2


@pytest.mark.asyncio
async def test_workflow_recovery_async(dbos: DBOS, config: DBOSConfig) -> None:
    DBOS.destroy(destroy_registry=True)
    dbos = DBOS(config=config)
    DBOS.launch()

    step_counter: int = 0
    wf_counter: int = 0
    value = "value"

    wf_event_loop_id: int = 0

    @DBOS.workflow()
    async def test_workflow(var: str, var2: str) -> str:
        nonlocal wf_counter, wf_event_loop_id
        wf_counter += 1
        wf_event_loop_id = id(asyncio.get_running_loop())
        output = await test_step(var2)
        assert output == var2
        return var

    @DBOS.step()
    async def test_step(var2: str) -> str:
        nonlocal step_counter
        step_counter += 1
        return var2

    test_event_loop_id = id(asyncio.get_running_loop())

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        assert (await test_workflow(value, value)) == value
    # Verify the workflow runs in the test event loop
    assert wf_event_loop_id == test_event_loop_id
    # Change the workflow status to pending
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .values({"status": "PENDING", "name": test_workflow.__qualname__})
            .where(SystemSchema.workflow_status.c.workflow_uuid == workflow_id)
        )

    # Run recovery (which is fundamentally sync) in a thread
    def recover_in_thread() -> Any:
        handles = DBOS._recover_pending_workflows()
        assert len(handles) == 1
        return handles[0].get_result()

    recovered_result = await asyncio.to_thread(recover_in_thread)
    assert recovered_result
    assert wf_counter == 2
    assert step_counter == 1
    # Verify the recovered workflow runs in the test event loop
    assert wf_event_loop_id == test_event_loop_id

    # Test that there was a recovery attempt of this
    stat = await DBOS.get_workflow_status_async(workflow_id)
    assert stat
    assert stat.recovery_attempts == 2


@pytest.mark.asyncio
async def test_recover_workflows_async(dbos: DBOS) -> None:
    @DBOS.workflow()
    async def target_workflow(x: int) -> int:
        return x

    @DBOS.workflow()
    async def recovering_workflow() -> int:
        return len(await DBOS.recover_workflows_async(["dead-executor"]))

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert (await target_workflow(5)) == 5
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .values({"status": "PENDING", "executor_id": "dead-executor"})
            .where(SystemSchema.workflow_status.c.workflow_uuid == wfid)
        )

    # The sync variant refuses to run on the event loop
    with pytest.raises(RuntimeError, match="recover_workflows_async"):
        DBOS.recover_workflows(["dead-executor"])

    # Recovery is rejected from within a workflow
    with pytest.raises(DBOSException, match="within a workflow or step"):
        await recovering_workflow()

    handles = await DBOS.recover_workflows_async(["dead-executor"])
    assert [h.get_workflow_id() for h in handles] == [wfid]
    assert (await handles[0].get_result()) == 5
    assert await DBOS.recover_workflows_async(["dead-executor"]) == []


@pytest.mark.asyncio
async def test_concurrent_patch_async(dbos: DBOS, config: DBOSConfig) -> None:
    # Calling DBOS.patch_async from concurrent tasks inside one workflow is
    # inherently nondeterministic: the position each patch marker lands at
    # depends on task scheduling, so a replay cannot reliably match markers
    # to patch calls. Instead of recording a scheduling-dependent history
    # (or corrupting the checkpoint counter and zombie-polling, see #714),
    # patch_async must detect the interleaving and fail the workflow with a
    # clean error.
    DBOS.destroy(destroy_registry=True)
    config["enable_patching"] = True
    DBOS(config=config)

    @DBOS.step()
    async def small_step(tag: str, i: int) -> str:
        await asyncio.sleep(0)
        return f"{tag}:{i}"

    async def patch_then_steps(tag: str) -> str:
        await DBOS.patch_async(tag)
        for i in range(5):
            await small_step(tag, i)
            await asyncio.sleep(0)
        return tag

    @DBOS.workflow()
    async def parallel_patch_workflow() -> List[str]:
        return list(
            await asyncio.gather(
                patch_then_steps("a"), patch_then_steps("b"), patch_then_steps("c")
            )
        )

    DBOS.launch()

    # The detection is deterministic: the gather schedules all three probes
    # before any of them can reserve a checkpoint position, so every task
    # that loses the race observes another task's reservation and raises.
    # Repeat to exercise many interleavings of which task wins the race.
    for i in range(15):
        wfid = f"concurrent-patch-{i}"
        with SetWorkflowID(wfid):
            with pytest.raises(DBOSPatchNondeterminismError, match="concurrently"):
                # The guard is generous because SQLite busy_timeout stalls can
                # reach 30s; it exists only so a regression cannot hang the test.
                await asyncio.wait_for(parallel_patch_workflow(), timeout=60.0)

        # The workflow fails cleanly rather than hanging or zombie-polling.
        status = await DBOS.get_workflow_status_async(wfid)
        assert status is not None
        assert status.status == "ERROR"


@pytest.mark.parametrize("adopt_main_loop", [False, True], ids=["owned", "adopted"])
def test_destroy_finalizes_only_owned_async_generators(
    config: DBOSConfig,
    cleanup_test_databases: None,
    tmp_path: Path,
    adopt_main_loop: bool,
) -> None:
    resource = (tmp_path / "stream.txt").open("w")

    async def source() -> AsyncGenerator[str, None]:
        try:
            yield "ready"
        finally:
            # Stream cleanup may need the event loop for another await.
            await asyncio.sleep(0)
            resource.close()

    stream = source()

    @DBOS.workflow()
    async def consume_one() -> str:
        # Keep the suspended stream alive so garbage collection cannot mask
        # whether runtime shutdown actually finalizes it.
        return await anext(stream)

    DBOS(config=config)
    try:
        if adopt_main_loop:

            async def scenario() -> None:
                DBOS.launch()
                handle = await DBOS.start_workflow_async(consume_one)
                assert await handle.get_result() == "ready"
                DBOS.destroy()
                # An application-owned loop and its streams remain usable.
                assert not resource.closed
                await stream.aclose()

            asyncio.run(scenario())
        else:
            DBOS.launch()
            handle = cast(WorkflowHandle[str], DBOS.start_workflow(consume_one))
            assert handle.get_result() == "ready"
            assert not resource.closed
            DBOS.destroy()
            assert resource.closed
    finally:
        DBOS.destroy(destroy_registry=True)
        asyncio.run(stream.aclose())
        resource.close()


@pytest.mark.asyncio
async def test_submit_coroutine_from_own_loop_raises_instead_of_hanging() -> None:
    """submit_coroutine must fail loudly, not deadlock, when called from its own loop.

    Blocking on .result() from the thread that runs the target loop can never
    complete (the loop can't run the coroutine while blocked waiting for it), so
    the call must raise rather than hang.
    """
    bg = BackgroundEventLoop()
    # start() adopts the currently-running loop (this test's loop) as the main loop.
    bg.start()
    try:

        async def noop() -> int:
            return 42

        assert bg.target_loop() is asyncio.get_running_loop()
        coro = noop()
        with pytest.raises(RuntimeError, match="deadlock"):
            bg.submit_coroutine(coro)
    finally:
        bg.stop()


def test_submit_coroutine_closes_a_coroutine_its_loop_refuses() -> None:
    """A stopped loop refuses the coroutine before any task wraps it, so
    submit_coroutine closes it instead of leaving it never awaited."""
    bg = BackgroundEventLoop()
    bg.start()
    bg.stop()

    async def noop() -> None:
        pass

    coro = noop()
    with pytest.raises(RuntimeError, match="Event loop is closed"):
        bg.submit_coroutine(coro)
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED


def _on_handover(
    loop: asyncio.AbstractEventLoop, callback: Callable[[int], None]
) -> None:
    """Call back with the running count of callbacks other threads have handed to the loop."""
    real, count = loop.call_soon_threadsafe, itertools.count(1)

    def counted(*args: Any, **kwargs: Any) -> Any:
        handle = real(*args, **kwargs)
        callback(next(count))
        return handle

    setattr(loop, "call_soon_threadsafe", counted)


def _submit_in_thread(
    bg: BackgroundEventLoop, coro: Any, start: threading.Event
) -> Tuple[threading.Thread, List[Any]]:
    """Submit once start is set, collecting the result or the exception raised."""
    outcome: List[Any] = []

    def submit() -> None:
        assert start.wait(10)
        try:
            outcome.append(bg.submit_coroutine(coro))
        except BaseException as e:
            outcome.append(e)

    thread = threading.Thread(target=submit, daemon=True)
    thread.start()
    return thread, outcome


def test_submit_coroutine_during_shutdown_closes_instead_of_hanging() -> None:
    """A coroutine handed over in the loop's last iteration is accepted but never run,
    which must not leave the submitter blocked forever."""
    bg = BackgroundEventLoop()
    bg.start()
    last_iteration, handed_over = threading.Event(), threading.Event()
    real_shutdown = bg._shutdown

    async def shutdown_then_hold() -> None:
        await real_shutdown()
        assert bg._loop is not None
        _on_handover(bg._loop, lambda _: handed_over.set())
        last_iteration.set()
        handed_over.wait(10)

    async def noop() -> None:
        pass

    coro = noop()
    bg._shutdown = shutdown_then_hold  # type: ignore[method-assign]
    submitter, outcome = _submit_in_thread(bg, coro, last_iteration)
    bg.stop()
    submitter.join(10)
    assert not submitter.is_alive()
    assert handed_over.is_set()
    assert [repr(e) for e in outcome] == ["RuntimeError('Event loop is closed')"]
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED


def test_submit_coroutine_finishing_as_the_loop_stops_returns_its_result() -> None:
    """A coroutine that finishes in the iteration that begins the shutdown still
    delivers its result."""
    bg = BackgroundEventLoop()
    bg.start()
    assert bg._loop is not None
    submitted, stopping, start = (threading.Event() for _ in range(3))

    async def finishes_at_once() -> str:
        return "result"

    # Hold the loop until it has both the coroutine and then the shutdown to run.
    bg._loop.call_soon_threadsafe(stopping.wait, 10)
    _on_handover(bg._loop, lambda n: (submitted if n == 1 else stopping).set())
    submitter, outcome = _submit_in_thread(bg, finishes_at_once(), start)
    start.set()
    assert submitted.wait(10)
    bg.stop()
    submitter.join(10)
    assert not submitter.is_alive()
    assert outcome == ["result"]


def test_submit_coroutine_runs_while_shutdown_waits_on_cleanup() -> None:
    """A stopping loop still runs what it is given until its cancelled tasks finish
    cleaning up: a refusal would be recorded as the calling workflow's error."""
    bg = BackgroundEventLoop()
    bg.start()
    running, cleaning, cleaned, start = (threading.Event() for _ in range(4))

    async def slow_cleanup() -> None:
        running.set()
        try:
            await asyncio.sleep(60)
        finally:
            cleaning.set()
            await asyncio.to_thread(cleaned.wait, 10)

    async def step() -> str:
        return "result"

    start.set()
    cancelled, _ = _submit_in_thread(bg, slow_cleanup(), start)
    assert running.wait(10)
    stopper = threading.Thread(target=bg.stop, daemon=True)
    stopper.start()
    try:
        assert cleaning.wait(10)
        assert bg.submit_coroutine(step()) == "result"
    finally:
        cleaned.set()
    stopper.join(10)
    cancelled.join(10)
    assert not stopper.is_alive() and not cancelled.is_alive()


def test_submit_coroutine_to_an_adopted_loop_that_closes() -> None:
    """The application's own loop can also close on a coroutine it accepted but never ran."""
    bg = BackgroundEventLoop()
    app_loop = asyncio.new_event_loop()
    last_iteration, handed_over = threading.Event(), threading.Event()

    async def noop() -> None:
        pass

    async def adopt() -> None:
        bg.set_main_loop()

    def finish() -> None:
        last_iteration.set()
        handed_over.wait(10)
        app_loop.stop()

    coro = noop()
    submitter, outcome = _submit_in_thread(bg, coro, last_iteration)
    try:
        app_loop.run_until_complete(adopt())
        _on_handover(app_loop, lambda _: handed_over.set())
        app_loop.call_soon(finish)
        app_loop.run_forever()
    finally:
        app_loop.close()
    submitter.join(10)
    assert not submitter.is_alive()
    assert handed_over.is_set()
    assert [repr(e) for e in outcome] == ["RuntimeError('Event loop is closed')"]
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED


def test_submit_coroutine_interrupted_after_handover_leaves_it_running() -> None:
    """An interrupt just after the loop accepts a coroutine must not close it mid-run."""
    bg = BackgroundEventLoop()
    bg.start()
    assert bg._loop is not None
    started, release, finished = (threading.Event() for _ in range(3))

    async def step() -> None:
        started.set()
        await asyncio.to_thread(release.wait, 10)
        finished.set()

    def interrupt(handover: int) -> None:
        if handover == 1:
            assert started.wait(10)
            raise KeyboardInterrupt

    _on_handover(bg._loop, interrupt)
    try:
        with pytest.raises(KeyboardInterrupt):
            bg.submit_coroutine(step())
        release.set()
        assert finished.wait(10)
    finally:
        release.set()
        bg.stop()


def test_submit_coroutine_raises_the_coroutines_own_timeout() -> None:
    bg = BackgroundEventLoop()
    bg.start()

    async def times_out() -> None:
        raise concurrent.futures.TimeoutError("its own")

    async def outlasts_a_wait() -> str:
        await asyncio.sleep(1.2)
        return "result"

    try:
        with pytest.raises(concurrent.futures.TimeoutError, match="its own"):
            bg.submit_coroutine(times_out())
        assert bg.submit_coroutine(outlasts_a_wait()) == "result"
    finally:
        bg.stop()


# Regression: a concurrent end_workflow() (shutdown) could blank an async child's id while its registration ran in a to_thread worker, persisting empty ids.


@pytest.mark.asyncio
async def test_async_child_id_survives_concurrent_context_clear(dbos: DBOS) -> None:
    """Deterministically reproduce the race: while the child's registration runs in
    a worker thread, clear the child context's workflow_id (exactly what shutdown's
    end_workflow() does). The recorded ids must still be correct, not empty."""

    @DBOS.workflow()
    async def child(x: int) -> int:
        return x

    @DBOS.workflow()
    async def parent(n: int) -> List[int]:
        return cast(List[int], await asyncio.gather(*[child(i) for i in range(n)]))

    real_check = dbos._sys_db.check_operation_execution
    real_init_child = dbos._sys_db.init_child_workflow
    fired: List[int] = []

    def check_and_clear(*args, **kwargs):  # type: ignore[no-untyped-def]
        # First sys-db call in the child's init_wf (to_thread worker); blanking workflow_id here simulates a concurrent end_workflow() on shutdown.
        result = real_check(*args, **kwargs)
        ctx = get_local_dbos_context()
        if ctx is not None and ctx.has_parent() and ctx.workflow_id:
            ctx._test_saved_wfid = ctx.workflow_id  # type: ignore[attr-defined]
            ctx.workflow_id = ""
            fired.append(1)
        return result

    def init_child_and_restore(*args, **kwargs):  # type: ignore[no-untyped-def]
        # Last sys-db call in init_wf; restore the id so the child's normal __exit__ stays consistent in this non-cancelled test.
        try:
            return real_init_child(*args, **kwargs)
        finally:
            ctx = get_local_dbos_context()
            saved = getattr(ctx, "_test_saved_wfid", "") if ctx is not None else ""
            if saved:
                ctx.workflow_id = saved  # type: ignore[union-attr]

    dbos._sys_db.check_operation_execution = check_and_clear  # type: ignore[method-assign]
    dbos._sys_db.init_child_workflow = init_child_and_restore  # type: ignore[method-assign]
    try:
        fanout = 5
        assert (await parent(fanout)) == list(range(fanout))
    finally:
        dbos._sys_db.check_operation_execution = real_check  # type: ignore[method-assign]
        dbos._sys_db.init_child_workflow = real_init_child  # type: ignore[method-assign]

    # The injection must have actually fired (otherwise the test proves nothing).
    assert len(fired) >= fanout

    # No corrupt rows anywhere in the system database.
    with dbos._sys_db.engine.connect() as c:
        empty_status = c.execute(
            sa.select(sa.func.count())
            .select_from(SystemSchema.workflow_status)
            .where(sa.func.length(SystemSchema.workflow_status.c.workflow_uuid) == 0)
        ).scalar()
        empty_links = c.execute(
            sa.select(sa.func.count())
            .select_from(SystemSchema.operation_outputs)
            .where(SystemSchema.operation_outputs.c.child_workflow_id == "")
        ).scalar()
        child_links = c.execute(
            sa.select(SystemSchema.operation_outputs.c.child_workflow_id).where(
                SystemSchema.operation_outputs.c.child_workflow_id.isnot(None)
            )
        ).fetchall()

    assert empty_status == 0
    assert empty_links == 0
    # Every recorded child link points at a real child workflow row.
    for (child_id,) in child_links:
        assert child_id
        status = dbos._sys_db.get_workflow_status(child_id)
        assert status is not None


def test_failed_dequeued_async_workflow_leaves_no_unretrieved_future(
    dbos: DBOS,
) -> None:
    """Regression test for https://github.com/dbos-inc/dbos-transact-py/issues/796

    The dequeue path discards its handle, so nothing ever awaits the workflow task.
    If its exception goes unretrieved, asyncio logs an ERROR of its own when the task
    is collected, on top of the error DBOS already logged: a false positive for the
    ordinary outcome of a queued workflow failing.
    """
    DBOS.register_queue("test_queue")
    message = "workflow-796-boom"

    @DBOS.workflow()
    async def failing_workflow() -> None:
        await asyncio.sleep(0.1)
        raise Exception(message)

    loop = dbos._background_event_loop.target_loop()
    assert loop is not None
    reported: List[Dict[str, Any]] = []

    def handler(_loop: asyncio.AbstractEventLoop, context: Dict[str, Any]) -> None:
        reported.append(context)

    def unretrieved(needle: str) -> List[Dict[str, Any]]:
        return [
            c
            for c in reported
            if "never retrieved" in str(c.get("message"))
            and needle in str(c.get("exception"))
        ]

    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(handler)
    try:
        handle = cast(
            WorkflowHandle[None], DBOS.enqueue_workflow("test_queue", failing_workflow)
        )
        with pytest.raises(Exception, match=message):
            handle.get_result()

        # The error is recorded before the task finishes, so wait for it to be released
        def workflow_task_released() -> None:
            assert not dbos._workflow_tasks

        retry_until_success(workflow_task_released, interval=0.1, max_attempts=50)
        for _ in range(3):
            gc.collect()
            time.sleep(0.1)

        leaked = unretrieved(message)
        assert leaked == [], f"asyncio reported an unretrieved future: {leaked}"

        # Prove the check is not vacuous: the detector must catch a genuine leak
        control = "workflow-796-control"

        def leak_a_future() -> None:
            future: asyncio.Future[None] = loop.create_future()
            future.set_exception(Exception(control))

        loop.call_soon_threadsafe(leak_a_future)

        def control_detected() -> None:
            gc.collect()
            assert unretrieved(control)

        retry_until_success(control_detected, interval=0.1, max_attempts=50)
    finally:
        loop.set_exception_handler(previous_handler)


def test_asyncio_run_keeps_dbos_executor(dbos: DBOS) -> None:
    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x + 1

    @DBOS.step()
    def step(x: int) -> int:
        return x + 1

    @DBOS.workflow()
    async def async_workflow(x: int) -> int:
        return await asyncio.to_thread(step, x)

    # asyncio.run() shuts down its loop's default executor on exit
    asyncio.run(DBOS.list_workflows_async())

    assert DBOS.start_workflow(workflow, 1).get_result() == 2
    assert asyncio.run(async_workflow(2)) == 3
    assert DBOS.start_workflow(workflow, 3).get_result() == 4


@pytest.mark.asyncio
async def test_check_async_raises_or_warns_on_an_event_loop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    from dbos._utils import check_async

    with pytest.raises(RuntimeError, match=r"fn\(\) was called .* Use await fn_async"):
        check_async("fn")
    with pytest.raises(RuntimeError, match=r"fn\(\) was called .* Use other instead"):
        check_async("fn", alternative="other")

    # With warn, the call goes ahead and the blocked loop is only logged.
    original_propagate = logging.getLogger("dbos").propagate
    logging.getLogger("dbos").propagate = True
    try:
        with caplog.at_level(logging.WARNING, "dbos"):
            check_async(
                "Queue.limiter", alternative="Queue.get_limiter_async", warn=True
            )
            check_async("Queue.set_limiter", warn=True)
    finally:
        logging.getLogger("dbos").propagate = original_propagate
    assert [r.getMessage().split(". ")[-1] for r in caplog.records] == [
        "Use 'Queue.get_limiter_async' instead.",
        "Use 'Queue.set_limiter_async' instead.",
    ]

    # Off an event loop, neither mode does anything.
    await asyncio.to_thread(check_async, "fn")

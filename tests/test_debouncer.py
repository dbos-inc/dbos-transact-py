import asyncio
import threading
import time
import types
import uuid
from typing import Any, Optional, cast

import pytest
import sqlalchemy as sa

from dbos import (
    DBOS,
    DBOSClient,
    DBOSConfiguredInstance,
    Debouncer,
    DebouncerClient,
    DurableObject,
    SetWorkflowID,
    WorkflowHandle,
    WorkflowHandleAsync,
)
from dbos._client import EnqueueOptions
from dbos._context import SetEnqueueOptions, SetWorkflowTimeout
from dbos._debouncer import _classify_bounce, debounce_deduplication_id
from dbos._debug_trigger import DebugAction, DebugTriggers
from dbos._error import DBOSException, DBOSQueueDeduplicatedError
from dbos._queue import Queue
from dbos._registrations import get_dbos_func_name
from dbos._schemas.system_database import SystemSchema
from dbos._sys_db import DebounceIdentity
from dbos._utils import INTERNAL_QUEUE_NAME, GlobalParams
from tests.conftest import (
    reexecute_workflow_by_id,
    retry_until_success,
    set_workflow_status,
    using_sharding,
)

pytestmark = pytest.mark.skipif(
    using_sharding(), reason="Debouncing is not supported on a sharded system database"
)


def test_debouncer(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    first_value, second_value, third_value, fourth_value = 0, 1, 2, 3

    @DBOS.step()
    def generate_uuid() -> str:
        return str(uuid.uuid4())

    def debouncer_test() -> None:
        debounce_period = 2

        debouncer = Debouncer.create(workflow)
        first_handle = debouncer.debounce("key", debounce_period, first_value)
        debouncer = Debouncer.create(workflow)
        second_handle = debouncer.debounce("key", debounce_period, second_value)
        assert first_handle.workflow_id == second_handle.workflow_id
        assert first_handle.get_result() == second_value
        assert second_handle.get_result() == second_value

        debouncer = Debouncer.create(workflow)
        third_handle = debouncer.debounce("key", debounce_period, third_value)
        debouncer = Debouncer.create(workflow)
        fourth_handle = debouncer.debounce("key", debounce_period, fourth_value)
        assert third_handle.workflow_id != first_handle.workflow_id
        assert third_handle.workflow_id == fourth_handle.workflow_id
        assert third_handle.get_result() == fourth_value
        assert fourth_handle.get_result() == fourth_value

        # Test SetWorkflowID works
        wfid = generate_uuid()
        with SetWorkflowID(wfid):
            handle = debouncer.debounce("key", debounce_period, first_value)
        assert handle.workflow_id == wfid
        assert handle.get_result() == first_value

    # First, run the test operations directly
    debouncer_test()

    # Then, run the test operations inside a workflow and verify they work there
    debouncer_test_workflow = DBOS.workflow()(debouncer_test)
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        debouncer_test_workflow()

    # Rerun the workflow, verify it looks up by name and still works
    set_workflow_status(dbos._sys_db, wfid, "PENDING")
    DBOS._recover_pending_workflows()
    DBOS.retrieve_workflow(wfid).get_result()


def test_debouncer_timeout(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    first_value, second_value, third_value, fourth_value = 0, 1, 2, 3

    # Set a huge period but small timeout, verify workflows start after the timeout
    debouncer = Debouncer.create(
        workflow,
        debounce_timeout_sec=2,
    )
    long_debounce_period = 10000000

    first_handle = debouncer.debounce("key", long_debounce_period, first_value)
    second_handle = debouncer.debounce("key", long_debounce_period, second_value)
    assert first_handle.workflow_id == second_handle.workflow_id
    assert first_handle.get_result() == second_value
    assert second_handle.get_result() == second_value

    third_handle = debouncer.debounce("key", long_debounce_period, third_value)
    fourth_handle = debouncer.debounce("key", long_debounce_period, fourth_value)
    assert third_handle.workflow_id != first_handle.workflow_id
    assert third_handle.workflow_id == fourth_handle.workflow_id
    assert third_handle.get_result() == fourth_value
    assert fourth_handle.get_result() == fourth_value

    # Submit first with a long period then with a short one, verify workflows start on time
    debouncer = Debouncer.create(
        workflow,
    )
    short_debounce_period = 1

    first_handle = debouncer.debounce("key", long_debounce_period, first_value)
    second_handle = debouncer.debounce("key", short_debounce_period, second_value)
    assert fourth_handle.workflow_id != first_handle.workflow_id
    assert first_handle.workflow_id == second_handle.workflow_id
    assert first_handle.get_result() == second_value
    assert second_handle.get_result() == second_value


def test_multiple_debouncers(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    first_value, second_value, third_value, fourth_value = 0, 1, 2, 3

    # Set a huge period but small timeout, verify workflows start after the timeout
    debouncer_one = Debouncer.create(workflow)
    debouncer_two = Debouncer.create(workflow)
    debounce_period = 2

    first_handle = debouncer_one.debounce("key_one", debounce_period, first_value)
    second_handle = debouncer_one.debounce("key_one", debounce_period, second_value)
    third_handle = debouncer_two.debounce("key_two", debounce_period, third_value)
    fourth_handle = debouncer_two.debounce("key_two", debounce_period, fourth_value)
    assert first_handle.workflow_id == second_handle.workflow_id
    assert first_handle.workflow_id != third_handle.workflow_id
    assert third_handle.workflow_id == fourth_handle.workflow_id
    assert first_handle.get_result() == second_value
    assert second_handle.get_result() == second_value
    assert third_handle.get_result() == fourth_value
    assert fourth_handle.get_result() == fourth_value


def test_debouncer_queue_from_workflow_is_replay_safe(dbos: DBOS) -> None:
    @DBOS.workflow()
    def target(x: int) -> int:
        return x

    queue_name = f"debounce-q-{uuid.uuid4()}"
    DBOS.register_queue(queue_name)
    debouncer = Debouncer.create(target, queue=queue_name)
    bad_debouncer = Debouncer.create(target, queue=f"no-such-queue-{uuid.uuid4()}")

    @DBOS.workflow()
    def debounce_workflow(x: int) -> int:
        return debouncer.debounce(str(uuid.uuid4()), 0.1, x).get_result()

    handle = DBOS.start_workflow(debounce_workflow, 7)
    assert handle.get_result() == 7
    steps = [s["function_name"] for s in DBOS.list_workflow_steps(handle.workflow_id)]
    # The queue lookup adds no step of its own.
    assert steps == [
        "DBOS.debounce_delayed_workflow",
        get_dbos_func_name(target),
        "DBOS.getResult",
    ]

    # The queue check is recorded with the bounce, so replay after the queue
    # is deleted returns the recorded outcome instead of raising.
    DBOS.delete_queue(queue_name)
    forked = DBOS.fork_workflow(handle.workflow_id, len(steps) + 1)
    assert forked.get_result() == 7

    # An undeclared queue still raises, from a workflow and outside one.
    @DBOS.workflow()
    def bad_debounce_workflow() -> None:
        bad_debouncer.debounce("key", 0.1, 1)

    bad_workflow_id = str(uuid.uuid4())
    with pytest.raises(Exception, match="Invalid queue name provided to debouncer"):
        with SetWorkflowID(bad_workflow_id):
            bad_debounce_workflow()
    # In a workflow, the failed check is recorded as the bounce step's error.
    bad_steps = DBOS.list_workflow_steps(bad_workflow_id)
    assert [s["function_name"] for s in bad_steps] == ["DBOS.debounce_delayed_workflow"]
    assert bad_steps[0]["error"] is not None
    with pytest.raises(Exception, match="Invalid queue name provided to debouncer"):
        bad_debouncer.debounce("key", 0.1, 1)


def test_debouncer_queue(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    first_value, second_value, third_value, fourth_value = 0, 1, 2, 3
    queue = DBOS.register_queue("test-queue")

    debouncer = Debouncer.create(workflow, queue=queue)
    debounce_period_sec = 2

    first_handle = debouncer.debounce("key", debounce_period_sec, first_value)
    second_handle = debouncer.debounce("key", debounce_period_sec, second_value)
    assert first_handle.workflow_id == second_handle.workflow_id
    assert first_handle.get_result() == second_value
    assert second_handle.get_result() == second_value
    assert second_handle.get_status().queue_name == queue.name

    # Test SetWorkflowTimeout works
    with SetWorkflowTimeout(5.0):
        third_handle = debouncer.debounce("key", debounce_period_sec, third_value)
        fourth_handle = debouncer.debounce("key", debounce_period_sec, fourth_value)
    assert third_handle.workflow_id != first_handle.workflow_id
    assert third_handle.workflow_id == fourth_handle.workflow_id
    assert third_handle.get_result() == fourth_value
    assert fourth_handle.get_result() == fourth_value
    assert fourth_handle.get_status().queue_name == queue.name
    assert fourth_handle.get_status().workflow_timeout_ms == 5000.0
    assert fourth_handle.get_status().workflow_deadline_epoch_ms

    # Test SetWorkflowID works
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = debouncer.debounce("key", debounce_period_sec, first_value)
    assert handle.workflow_id == wfid
    assert handle.get_result() == first_value
    assert handle.get_status().queue_name == queue.name

    # SetEnqueueOptions app_version passes through (deduplication_id/delay/priority are rejected, see test_debounce_rejects_*).
    test_version = "test_version"
    GlobalParams.app_version = test_version
    with SetEnqueueOptions(app_version=test_version):
        handle = debouncer.debounce("key", debounce_period_sec, first_value)
    assert handle.get_result() == first_value
    assert handle.get_status().queue_name == queue.name
    assert handle.get_status().app_version == test_version

    # The queue argument also accepts a queue name as a string.
    debouncer_by_name = Debouncer.create(workflow, queue=queue.name)
    name_handle = debouncer_by_name.debounce(
        "string-key", debounce_period_sec, first_value
    )
    assert name_handle.get_result() == first_value
    assert name_handle.get_status().queue_name == queue.name


@pytest.mark.asyncio
async def test_debouncer_async(dbos: DBOS) -> None:

    @DBOS.workflow()
    async def workflow_async(x: int) -> int:
        return x

    first_value, second_value, third_value, fourth_value = 0, 1, 2, 3

    debouncer = Debouncer.create_async(workflow_async)
    debounce_period_sec = 2

    first_handle = await debouncer.debounce_async(
        "key", debounce_period_sec, first_value
    )
    second_handle = await debouncer.debounce_async(
        "key", debounce_period_sec, second_value
    )
    assert first_handle.workflow_id == second_handle.workflow_id
    assert await first_handle.get_result() == second_value
    assert await second_handle.get_result() == second_value

    third_handle = await debouncer.debounce_async(
        "key", debounce_period_sec, third_value
    )
    fourth_handle = await debouncer.debounce_async(
        "key", debounce_period_sec, fourth_value
    )
    assert third_handle.workflow_id != first_handle.workflow_id
    assert third_handle.workflow_id == fourth_handle.workflow_id
    assert await third_handle.get_result() == fourth_value
    assert await fourth_handle.get_result() == fourth_value


def test_debouncer_client(dbos: DBOS, client: DBOSClient) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    first_value, second_value, third_value, fourth_value = 0, 1, 2, 3
    DBOS.register_queue("test-queue")

    options: EnqueueOptions = {
        "workflow_name": workflow.__qualname__,
        "queue_name": "test-queue",
    }
    debouncer = DebouncerClient(client, options)
    debounce_period_sec = 2

    first_handle: WorkflowHandle[int] = debouncer.debounce(
        "key", debounce_period_sec, first_value
    )
    second_handle: WorkflowHandle[int] = debouncer.debounce(
        "key", debounce_period_sec, second_value
    )
    assert first_handle.workflow_id == second_handle.workflow_id
    assert first_handle.get_result() == second_value
    assert second_handle.get_result() == second_value

    third_handle: WorkflowHandle[int] = debouncer.debounce(
        "key", debounce_period_sec, third_value
    )
    fourth_handle: WorkflowHandle[int] = debouncer.debounce(
        "key", debounce_period_sec, fourth_value
    )
    assert third_handle.workflow_id != first_handle.workflow_id
    assert third_handle.workflow_id == fourth_handle.workflow_id
    assert third_handle.get_result() == fourth_value
    assert fourth_handle.get_result() == fourth_value

    wfid = str(uuid.uuid4())
    options["workflow_id"] = wfid
    handle: WorkflowHandle[int] = debouncer.debounce(
        "key", debounce_period_sec, first_value
    )
    assert handle.workflow_id == wfid
    assert handle.get_result() == first_value


@pytest.mark.asyncio
async def test_debouncer_client_async(dbos: DBOS, client: DBOSClient) -> None:

    @DBOS.workflow()
    async def workflow_async(x: int) -> int:
        return x

    first_value, second_value, third_value, fourth_value = 0, 1, 2, 3
    await DBOS.register_queue_async("test-queue")

    options: EnqueueOptions = {
        "workflow_name": workflow_async.__qualname__,
        "queue_name": "test-queue",
    }
    debouncer = DebouncerClient(client, options)
    debounce_period_sec = 2

    first_handle: WorkflowHandleAsync[int] = await debouncer.debounce_async(
        "key", debounce_period_sec, first_value
    )
    second_handle: WorkflowHandleAsync[int] = await debouncer.debounce_async(
        "key", debounce_period_sec, second_value
    )
    assert first_handle.workflow_id == second_handle.workflow_id
    assert await first_handle.get_result() == second_value
    assert await second_handle.get_result() == second_value

    third_handle: WorkflowHandleAsync[int] = await debouncer.debounce_async(
        "key", debounce_period_sec, third_value
    )
    fourth_handle: WorkflowHandleAsync[int] = await debouncer.debounce_async(
        "key", debounce_period_sec, fourth_value
    )
    assert third_handle.workflow_id != first_handle.workflow_id
    assert third_handle.workflow_id == fourth_handle.workflow_id
    assert await third_handle.get_result() == fourth_value
    assert await fourth_handle.get_result() == fourth_value

    wfid = str(uuid.uuid4())
    options["workflow_id"] = wfid
    handle: WorkflowHandleAsync[int] = await debouncer.debounce_async(
        "key", debounce_period_sec, first_value
    )
    assert handle.workflow_id == wfid
    assert await handle.get_result() == first_value


def test_debounce_flip_clears_dedup(dbos: DBOS) -> None:

    started = threading.Event()
    blocker = threading.Event()

    @DBOS.workflow()
    def workflow(x: int) -> int:
        started.set()
        blocker.wait()
        return x

    debouncer = Debouncer.create(workflow)
    # A huge period keeps the workflow DELAYED until a later bounce shortens it.
    handle = debouncer.debounce("key", 1000000, 1)

    # While delayed, the workflow is marked debounced and holds the debounce key.
    status = dbos._sys_db.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status["status"] == "DELAYED"
    assert status["is_debounced"] is True
    assert status["deduplication_id"] == f"{get_dbos_func_name(workflow)}-key"

    # A bounce shortens the delay and replaces the input; the same workflow runs.
    handle2 = debouncer.debounce("key", 1, 2)
    assert handle2.workflow_id == handle.workflow_id

    # Wait for the flip: the workflow starts but blocks, so it's in flight, not complete.
    assert started.wait(timeout=60)

    # The flip cleared the debounce key; assert while still running since completion also clears it.
    status = dbos._sys_db.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status["status"] == "PENDING"
    assert status["deduplication_id"] is None

    # A same-key debounce therefore starts fresh even before the first workflow finishes.
    handle3 = debouncer.debounce("key", 1, 3)
    assert handle3.workflow_id != handle.workflow_id

    blocker.set()
    assert handle2.get_result() == 2
    assert handle3.get_result() == 3


def test_debounce_cancel_then_redebounce(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    debouncer = Debouncer.create(workflow)
    handle = debouncer.debounce("key", 1000000, 1)
    status = dbos._sys_db.get_workflow_status(handle.workflow_id)
    assert status is not None and status["status"] == "DELAYED"

    # Cancelling a delayed debounced workflow clears its debounce key.
    DBOS.cancel_workflow(handle.workflow_id)

    # A new debounce with the same key therefore starts a fresh workflow.
    handle2 = debouncer.debounce("key", 1, 2)
    assert handle2.workflow_id != handle.workflow_id
    assert handle2.get_result() == 2


def test_debounce_deadline_caps_initial_delay(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    # A huge period with a finite timeout: the delay is capped at the deadline.
    debouncer = Debouncer.create(workflow, debounce_timeout_sec=1000)
    handle = debouncer.debounce("key", 1000000, 1)

    status = dbos._sys_db.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status["status"] == "DELAYED"
    assert status["is_debounced"] is True
    assert status["debounce_deadline_epoch_ms"] is not None
    assert status["delay_until_epoch_ms"] is not None
    assert status["delay_until_epoch_ms"] <= status["debounce_deadline_epoch_ms"]

    DBOS.cancel_workflow(handle.workflow_id)


def test_debounce_user_dedup_conflict_raises(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        DBOS.sleep(1000000)
        return x

    # A non-debounced workflow occupies the debounce key on the internal queue.
    dedup_id = f"{get_dbos_func_name(workflow)}-key"
    internal_queue = dbos._registry.get_internal_queue()
    with SetEnqueueOptions(deduplication_id=dedup_id):
        blocker = internal_queue.enqueue(workflow, 1)

    # The key is held by a non-debounced workflow, so debouncing it surfaces the dedup conflict rather than hijacking it.
    debouncer = Debouncer.create(workflow)
    with pytest.raises(DBOSQueueDeduplicatedError):
        debouncer.debounce("key", 1, 2)

    DBOS.cancel_workflow(blocker.workflow_id)


def test_debounce_fixed_workflow_id_reuse(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    debouncer = Debouncer.create(workflow)

    # Pinning the same workflow ID across debounces of one key must still bounce the existing workflow (last input wins), not drop it on a workflow_uuid collision.
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        first_handle = debouncer.debounce("key", 2, 1)
    with SetWorkflowID(wfid):
        second_handle = debouncer.debounce("key", 2, 2)
    assert first_handle.workflow_id == wfid
    assert second_handle.workflow_id == wfid
    assert first_handle.get_result() == 2
    assert second_handle.get_result() == 2

    # A huge initial period then a short one under the same pinned ID must still shorten the delay so the workflow runs.
    wfid2 = str(uuid.uuid4())
    with SetWorkflowID(wfid2):
        third_handle = debouncer.debounce("key2", 1000000, 3)
    with SetWorkflowID(wfid2):
        fourth_handle = debouncer.debounce("key2", 1, 4)
    assert third_handle.workflow_id == wfid2
    assert fourth_handle.workflow_id == wfid2
    assert fourth_handle.get_result() == 4


def test_debounce_inworkflow_does_not_inherit_parent_deadline(dbos: DBOS) -> None:

    ran = {"child": False}

    @DBOS.workflow()
    def child(x: int) -> int:
        ran["child"] = True
        return x

    debouncer = Debouncer.create(child)

    # Debounce inside a workflow whose timeout (1s) is shorter than the debounce delay (3s); the debounced workflow must not inherit the parent's deadline or it would be cancelled before running.
    @DBOS.workflow()
    def parent() -> str:
        handle = debouncer.debounce("deadline-key", 3.0, 5)
        return handle.workflow_id

    with SetWorkflowTimeout(1.0):
        parent_handle = DBOS.start_workflow(parent)
    child_wfid = parent_handle.get_result()

    # The debounced workflow carries no inherited deadline while delayed.
    status = dbos._sys_db.get_workflow_status(child_wfid)
    assert status is not None
    assert status["status"] == "DELAYED"
    assert status["workflow_deadline_epoch_ms"] is None

    # It runs to completion after the delay rather than being cancelled.
    child_handle: WorkflowHandle[int] = DBOS.retrieve_workflow(child_wfid)
    assert child_handle.get_result() == 5
    assert ran["child"] is True
    assert child_handle.get_status().status == "SUCCESS"


def test_debounce_inworkflow_replay_is_deterministic(dbos: DBOS) -> None:

    child_runs = {"count": 0}

    @DBOS.workflow()
    def child(x: int) -> int:
        child_runs["count"] += 1
        return x

    debouncer = Debouncer.create(child)

    parent_body_runs = {"count": 0}

    @DBOS.workflow()
    def parent() -> str:
        parent_body_runs["count"] += 1
        handle = debouncer.debounce("replay-key", 1.0, 7)
        return handle.workflow_id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        parent_handle = DBOS.start_workflow(parent)
    child_wfid = parent_handle.get_result()
    assert parent_body_runs["count"] == 1

    # Force the parent to replay from its checkpoint: the bounce step and enqueue are checkpointed, so replay must re-run the body, return the same child id, and not enqueue a second child.
    set_workflow_status(dbos._sys_db, wfid, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    replayed = [h for h in recovery_handles if h.workflow_id == wfid]
    assert len(replayed) == 1
    assert replayed[0].get_result() == child_wfid
    assert parent_body_runs["count"] == 2

    # Exactly one child workflow exists for this key: replay did not double-enqueue.
    child_name = get_dbos_func_name(child)
    assert len(DBOS.list_workflows(name=child_name)) == 1

    # The single debounced child runs to completion exactly once.
    child_handle: WorkflowHandle[int] = DBOS.retrieve_workflow(child_wfid)
    assert child_handle.get_result() == 7
    assert child_runs["count"] == 1


def test_debounce_retries_replayed_portable_dedup_error(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Regression test: when an in-workflow debounce's fresh enqueue loses the dedup race, the
    # DBOSQueueDeduplicatedError is checkpointed at the parent's function ID. On replay it is
    # re-raised from that checkpoint, but a workflow using portable (cross-language JSON)
    # serialization deserializes it to a PortableWorkflowError carrying only the original type
    # name -- not the original type. The retry loop must still recognize that form and bounce the
    # existing workflow; otherwise the replayed workflow errors instead of retrying.
    from dbos._serialization import PortableWorkflowError

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    debouncer = Debouncer.create(workflow)

    original_enqueue = Queue.enqueue
    enqueue_calls = {"count": 0}

    def enqueue_raising_portable_dedup_once(
        self: Queue, func: Any, *args: Any, **kwargs: Any
    ) -> Any:
        # The first enqueue raises the exact object a replay produces from a checkpointed,
        # portable-serialized dedup error; subsequent enqueues behave normally.
        enqueue_calls["count"] += 1
        if enqueue_calls["count"] == 1:
            raise PortableWorkflowError(
                "Workflow was deduplicated",
                DBOSQueueDeduplicatedError.__name__,
                None,
                None,
            )
        return original_enqueue(self, func, *args, **kwargs)

    monkeypatch.setattr(Queue, "enqueue", enqueue_raising_portable_dedup_once)

    handle = debouncer.debounce("portable-key", 0.5, 5)

    # The loop recognized the replay-form dedup error and retried instead of propagating it.
    assert enqueue_calls["count"] == 2
    assert handle.get_result() == 5


def test_debounce_rejects_caller_dedup_and_delay(
    dbos: DBOS, client: DBOSClient
) -> None:
    # A debounce owns the workflow's deduplication ID and delay, and priority cannot apply to a debounced enqueue, so a caller that sets any of them must fail loudly rather than have it silently ignored or break later.

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    debouncer = Debouncer.create(workflow)

    # Local: a caller-set deduplication_id is rejected.
    with pytest.raises(DBOSException, match="deduplication_id"):
        with SetEnqueueOptions(deduplication_id="caller-dedup"):
            debouncer.debounce("k", 1.0, 1)

    # Local: a caller-set delay is rejected.
    with pytest.raises(DBOSException, match="delay"):
        with SetEnqueueOptions(delay_seconds=100.0):
            debouncer.debounce("k", 1.0, 1)

    # Local: a caller-set priority is rejected.
    with pytest.raises(DBOSException, match="priority"):
        with SetEnqueueOptions(priority=1):
            debouncer.debounce("k", 1.0, 1)

    # No conflicting option left a workflow behind.
    assert len(DBOS.list_workflows(name=get_dbos_func_name(workflow))) == 0

    DBOS.register_queue("reject-queue")

    # Client: a deduplication_id in the workflow options is rejected.
    dedup_client = DebouncerClient(
        client,
        {
            "workflow_name": workflow.__qualname__,
            "queue_name": "reject-queue",
            "deduplication_id": "caller-dedup",
        },
    )
    with pytest.raises(DBOSException, match="deduplication_id"):
        dedup_client.debounce("k", 1.0, 1)

    # Client: a delay in the workflow options is rejected.
    delay_client = DebouncerClient(
        client,
        {
            "workflow_name": workflow.__qualname__,
            "queue_name": "reject-queue",
            "delay_seconds": 100.0,
        },
    )
    with pytest.raises(DBOSException, match="delay"):
        delay_client.debounce("k", 1.0, 1)

    # Client: a priority in the workflow options is rejected.
    priority_client = DebouncerClient(
        client,
        {
            "workflow_name": workflow.__qualname__,
            "queue_name": "reject-queue",
            "priority": 1,
        },
    )
    with pytest.raises(DBOSException, match="priority"):
        priority_client.debounce("k", 1.0, 1)


def test_debounce_bounce_path_does_not_leak_pinned_id(dbos: DBOS) -> None:
    # Regression test: a SetWorkflowID pinned around a debounce that coalesces (bounce path) is captured by the debounce and must not stay armed on the workflow's context, or the next child workflow the parent starts would silently run under the pinned ID.

    @DBOS.workflow()
    def child(x: int) -> int:
        return x

    @DBOS.workflow()
    def other(x: int) -> int:
        return x

    debouncer = Debouncer.create(child)

    @DBOS.workflow()
    def parent(pinned_id: str) -> tuple[str, str]:
        # The first call creates the delayed workflow; the pinned second call bounces it, so the pinned ID goes unused.
        first = debouncer.debounce("leak-key", 1000000, 1)
        with SetWorkflowID(pinned_id):
            bounced = debouncer.debounce("leak-key", 1000000, 2)
        assert bounced.workflow_id == first.workflow_id
        next_handle = DBOS.start_workflow(other, 3)
        return first.workflow_id, next_handle.workflow_id

    pinned_id = str(uuid.uuid4())
    delayed_wfid, next_wfid = DBOS.start_workflow(parent, pinned_id).get_result()

    # The next child workflow did not inherit the unused pinned ID.
    assert next_wfid != pinned_id
    assert DBOS.retrieve_workflow(next_wfid).get_result() == 3

    DBOS.cancel_workflow(delayed_wfid)


def test_debounce_pinned_id_survives_enqueue_dedup_race(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Regression test: a fresh-enqueue attempt consumes a SetWorkflowID-pinned ID from the context before its INSERT can lose the dedup race. The retry loop must re-apply the pinned ID so the workflow is still created under it, not a generated UUID.

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    debouncer = Debouncer.create(workflow)

    original_init = dbos._sys_db.init_workflow
    init_calls = {"count": 0}

    def init_raising_dedup_once(*args: Any, **kwargs: Any) -> Any:
        # The first enqueue's insert loses the dedup race after the pinned ID was already consumed; later calls behave normally.
        init_calls["count"] += 1
        if init_calls["count"] == 1:
            raise DBOSQueueDeduplicatedError("racer", "queue", "dedup")
        return original_init(*args, **kwargs)

    monkeypatch.setattr(dbos._sys_db, "init_workflow", init_raising_dedup_once)

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = debouncer.debounce("pin-race-key", 0.5, 7)

    # The retried enqueue reused the pinned ID rather than minting a random one.
    assert init_calls["count"] >= 2
    assert handle.workflow_id == wfid
    assert handle.get_result() == 7


def test_debounce_key_collision_between_workflows(
    dbos: DBOS, client: DBOSClient
) -> None:
    # Regression test: "colw"+"b-k" and "colw-b"+"k" both yield dedup ID "colw-b-k" (hyphenated names are client-only).
    # The collider must surface the conflict, not overwrite the other workflow's row.
    queue_name = f"collision-queue-{uuid.uuid4()}"
    DBOS.register_queue(queue_name)

    debouncer_a = DebouncerClient(
        client, {"workflow_name": "colw", "queue_name": queue_name}
    )
    debouncer_b = DebouncerClient(
        client, {"workflow_name": "colw-b", "queue_name": queue_name}
    )

    # A huge period keeps workflow "colw" DELAYED, holding dedup ID "colw-b-k".
    handle_a: WorkflowHandle[int] = debouncer_a.debounce("b-k", 1000000, 1)
    status = dbos._sys_db.get_workflow_status(handle_a.workflow_id)
    assert status is not None
    assert status["status"] == "DELAYED"
    assert status["deduplication_id"] == "colw-b-k"

    # The colliding debounce for workflow "colw-b" raises instead of hijacking the row.
    with pytest.raises(DBOSQueueDeduplicatedError):
        debouncer_b.debounce("k", 1, 2)

    # The victim is untouched: still DELAYED under its own name.
    status = dbos._sys_db.get_workflow_status(handle_a.workflow_id)
    assert status is not None
    assert status["status"] == "DELAYED"
    assert status["name"] == "colw"

    # A same-name bounce still coalesces onto the existing workflow.
    handle_a2: WorkflowHandle[int] = debouncer_a.debounce("b-k", 1000000, 3)
    assert handle_a2.workflow_id == handle_a.workflow_id

    DBOS.cancel_workflow(handle_a.workflow_id)


def test_debounce_ownership_across_applications(dbos: DBOS, config: Any) -> None:
    """A dedup key is a global address, so bouncing claims the holder and a peer
    contending for it collides rather than overwriting the owner's inputs."""
    queue_name = f"cross-app-queue-{uuid.uuid4()}"
    DBOS.register_queue(queue_name)
    url = config["system_database_url"]
    nameless = DBOSClient(system_database_url=url)
    client_a = DBOSClient(system_database_url=url, application_name="app-a")
    client_b = DBOSClient(system_database_url=url, application_name="app-b")

    def owner_of(workflow_id: str) -> Any:
        status = dbos._sys_db.get_workflow_status(workflow_id)
        assert status is not None and status["status"] == "DELAYED"
        return status["application_name"]

    try:
        opts: Any = {"workflow_name": "shared_wf", "queue_name": queue_name}
        # A huge period keeps the workflow DELAYED, holding the key.
        handle: WorkflowHandle[int] = DebouncerClient(nameless, opts).debounce(
            "k", 1000000, 1
        )
        assert owner_of(handle.workflow_id) is None

        # Bouncing an unclaimed holder claims it, as dequeue does.
        again: WorkflowHandle[int] = DebouncerClient(client_a, opts).debounce(
            "k", 1000000, 2
        )
        assert again.workflow_id == handle.workflow_id
        assert owner_of(handle.workflow_id) == "app-a"

        # Pinned directly, so a regression fails here rather than by spinning until the timeout.
        assert (
            _classify_bounce(
                {
                    "bounced_workflow_id": None,
                    "holder_workflow_id": handle.workflow_id,
                    "holder_is_debounced": True,
                    "holder_workflow_name": "shared_wf",
                    "holder_application_name": "app-a",
                    "holder_identity_matches": True,
                },
                "shared_wf",
                "app-b",
            )
            == "raise"
        )

        # Same workflow name, same key, different application: a conflict, not a takeover.
        with pytest.raises(DBOSQueueDeduplicatedError):
            DebouncerClient(client_b, opts).debounce("k", 1, 3)
        assert owner_of(handle.workflow_id) == "app-a"

        # A nameless client has no identity to claim with, so it leaves the owner alone.
        DebouncerClient(nameless, opts).debounce("k", 1000000, 4)
        assert owner_of(handle.workflow_id) == "app-a"

        DBOS.cancel_workflow(handle.workflow_id)
    finally:
        for client in (nameless, client_a, client_b):
            client.destroy()


def test_debounce_targets_another_application(dbos: DBOS, config: Any) -> None:
    """Both debouncers can act for a named application: the fresh enqueue stamps it,
    later bounces from any caller naming the same target coalesce onto the holder,
    and a caller resolving to a different target collides."""
    client = DBOSClient(
        system_database_url=config["system_database_url"], application_name="app-a"
    )

    @DBOS.workflow()
    def wf(x: int) -> int:
        return x

    def owner_of(workflow_id: str) -> Any:
        status = dbos._sys_db.get_workflow_status(workflow_id)
        assert status is not None and status["status"] == "DELAYED"
        return status["application_name"]

    try:
        # Runtime debouncer acting for another application; a huge period keeps the holder DELAYED.
        debouncer = Debouncer.create(wf, application_name="other-app")
        first = debouncer.debounce("k", 1000000, 1)
        assert owner_of(first.workflow_id) == "other-app"
        assert debouncer.debounce("k", 1000000, 2).workflow_id == first.workflow_id

        # Cross-application rows carry no version, so the target's latest version runs them.
        status = dbos._sys_db.get_workflow_status(first.workflow_id)
        assert status is not None and status["app_version"] is None

        # A client with its own identity coalesces onto the same holder when it names the target.
        opts: Any = {
            "workflow_name": get_dbos_func_name(wf),
            "queue_name": INTERNAL_QUEUE_NAME,
        }
        targeted = DebouncerClient(client, opts, application_name="other-app")
        assert targeted.debounce("k", 1000000, 3).workflow_id == first.workflow_id
        assert owner_of(first.workflow_id) == "other-app"

        # Without naming the target, the client acts as itself and collides.
        with pytest.raises(DBOSQueueDeduplicatedError):
            DebouncerClient(client, opts).debounce("k", 1, 4)
        assert owner_of(first.workflow_id) == "other-app"

        DBOS.cancel_workflow(first.workflow_id)
    finally:
        client.destroy()


def test_debounce_delay_truncated_once(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    @DBOS.workflow()
    def workflow() -> None:
        pass

    # Far ahead of the real clock, so the workflow stays DELAYED.
    start_ms = 4_000_000_000_000
    clock = {**vars(time), "time": lambda: (start_ms + 0.9) / 1000}
    monkeypatch.setattr("dbos._debouncer.time", types.SimpleNamespace(**clock))

    # 0.9 ms + 1.9 ms is 2.8 ms; truncating each first would give 1 ms.
    handle = Debouncer.create(workflow).debounce("key", 0.0019)
    assert handle.get_status().delay_until_epoch_ms == start_ms + 2


def test_debounce_bounce_atomic_with_checkpoint(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Regression test (exactly-once): an in-workflow bounce commits atomically with its step
    # checkpoint. If the checkpoint write fails, the bounce must roll back with it; otherwise a
    # recovered parent would re-bounce or re-enqueue work that already committed, running it twice.
    runs = {"count": 0}

    @DBOS.workflow()
    def workflow(x: int) -> int:
        runs["count"] += 1
        return x

    debouncer = Debouncer.create(workflow)

    # A fresh debounced workflow, kept DELAYED by a huge period.
    w_handle = debouncer.debounce("atomic-key", 1000000, 1)
    status = dbos._sys_db.get_workflow_status(w_handle.workflow_id)
    assert status is not None and status["status"] == "DELAYED"
    delay_before = status["delay_until_epoch_ms"]
    assert delay_before is not None

    # The bounce's checkpoint write fails once, after the bounce UPDATE ran in the same transaction.
    original_record = dbos._sys_db._record_operation_result_txn
    fail = {"armed": True}

    def record_failing_once(*args: Any, **kwargs: Any) -> Any:
        if (
            fail["armed"]
            and args[0]["function_name"] == "DBOS.debounce_delayed_workflow"
        ):
            fail["armed"] = False
            raise RuntimeError("crash before checkpoint commit")
        return original_record(*args, **kwargs)

    monkeypatch.setattr(
        dbos._sys_db, "_record_operation_result_txn", record_failing_once
    )

    @DBOS.workflow()
    def parent() -> str:
        handle = debouncer.debounce("atomic-key", 2000000, 2)
        return handle.workflow_id

    pwfid = str(uuid.uuid4())
    with SetWorkflowID(pwfid):
        parent_handle = DBOS.start_workflow(parent)
    with pytest.raises(Exception, match="crash before checkpoint commit"):
        parent_handle.get_result()

    # The failed checkpoint rolled back the bounce with it: the delay (set in the same UPDATE as the inputs) is unchanged.
    status = dbos._sys_db.get_workflow_status(w_handle.workflow_id)
    assert status is not None
    assert status["status"] == "DELAYED"
    assert status["delay_until_epoch_ms"] == delay_before

    # Recovery replays the parent: no checkpoint exists, so the bounce re-executes and lands exactly once.
    set_workflow_status(dbos._sys_db, pwfid, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    replayed = [h for h in recovery_handles if h.workflow_id == pwfid]
    assert len(replayed) == 1
    assert replayed[0].get_result() == w_handle.workflow_id

    status = dbos._sys_db.get_workflow_status(w_handle.workflow_id)
    assert status is not None
    assert status["delay_until_epoch_ms"] is not None
    assert status["delay_until_epoch_ms"] > delay_before

    # Exactly one workflow exists for the key; shortening the delay runs it exactly once with the bounced input.
    assert len(DBOS.list_workflows(name=get_dbos_func_name(workflow))) == 1
    final_handle = debouncer.debounce("atomic-key", 0.5, 2)
    assert final_handle.workflow_id == w_handle.workflow_id
    assert final_handle.get_result() == 2
    assert runs["count"] == 1


def test_debounce_bounce_checkpoint_survives_post_commit_crash(dbos: DBOS) -> None:
    # Regression test (exactly-once): a crash immediately after the atomic bounce+checkpoint
    # commit must replay through the checkpoint on recovery -- same handle, no second bounce.

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    debouncer = Debouncer.create(workflow)
    w_handle = debouncer.debounce("post-commit-key", 1000000, 1)
    status = dbos._sys_db.get_workflow_status(w_handle.workflow_id)
    assert status is not None and status["status"] == "DELAYED"
    delay_before = status["delay_until_epoch_ms"]
    assert delay_before is not None

    @DBOS.workflow()
    def parent() -> str:
        handle = debouncer.debounce("post-commit-key", 2000000, 2)
        return handle.workflow_id

    # Crash the parent right after the bounce's transaction commits.
    DebugTriggers.set_debug_trigger(
        DebugTriggers.DEBUG_TRIGGER_STEP_COMMIT,
        DebugAction().set_exception_to_throw(
            RuntimeError("crash after checkpoint commit")
        ),
    )
    try:
        pwfid = str(uuid.uuid4())
        with SetWorkflowID(pwfid):
            parent_handle = DBOS.start_workflow(parent)
        with pytest.raises(Exception, match="crash after checkpoint commit"):
            parent_handle.get_result()
    finally:
        DebugTriggers.clear_debug_triggers()

    # The bounce and its checkpoint both committed before the crash.
    status = dbos._sys_db.get_workflow_status(w_handle.workflow_id)
    assert status is not None
    assert status["delay_until_epoch_ms"] is not None
    assert status["delay_until_epoch_ms"] > delay_before
    delay_after_crash = status["delay_until_epoch_ms"]

    # Replay short-circuits through the checkpoint: same handle, and no re-executed bounce re-extends the delay.
    set_workflow_status(dbos._sys_db, pwfid, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    replayed = [h for h in recovery_handles if h.workflow_id == pwfid]
    assert len(replayed) == 1
    assert replayed[0].get_result() == w_handle.workflow_id

    status = dbos._sys_db.get_workflow_status(w_handle.workflow_id)
    assert status is not None
    assert status["delay_until_epoch_ms"] == delay_after_crash

    DBOS.cancel_workflow(w_handle.workflow_id)


def _identity(
    partition: Optional[str] = None,
    config: Optional[str] = None,
    object_name: Optional[str] = None,
    object_id: Optional[str] = None,
) -> DebounceIdentity:
    return {
        "queue_partition_key": partition,
        "config_name": config,
        "object_name": object_name,
        "object_id": object_id,
    }


def test_debounce_deduplication_id_format() -> None:
    # Shared across SDKs, so pinned literally; JSON is encoded as JavaScript's JSON.stringify would.
    assert debounce_deduplication_id("wf", "k", _identity()) == "wf-k"
    assert (
        debounce_deduplication_id("wf", "k", _identity(partition="p"))
        == 'wf-["p",null,null,null,"k"]'
    )
    assert (
        debounce_deduplication_id("wf", "k-1", _identity(config="c"))
        == 'wf-[null,"c",null,null,"k-1"]'
    )
    assert (
        debounce_deduplication_id(
            "wf",
            'k"é',
            _identity(partition="a-1", object_name="Agent", object_id="x\n"),
        )
        == 'wf-["a-1",null,"Agent","x\\n","k\\"é"]'
    )


def test_debounce_on_partitioned_queue(dbos: DBOS, client: DBOSClient) -> None:
    @DBOS.workflow()
    def partitioned_workflow(x: int) -> int:
        return x

    queue = DBOS.register_queue("debounce_partitioned", partition_concurrency=1)
    debouncer = Debouncer.create(partitioned_workflow, queue=queue)
    period = 2

    # The same key coalesces within a partition and stays separate across partitions.
    with SetEnqueueOptions(queue_partition_key="a"):
        a1 = debouncer.debounce("k", period, 1)
        a2 = debouncer.debounce("k", period, 2)
    with SetEnqueueOptions(queue_partition_key="b"):
        b1 = debouncer.debounce("k", period, 3)
    assert a1.workflow_id == a2.workflow_id
    assert b1.workflow_id != a1.workflow_id
    assert (a1.get_result(), b1.get_result()) == (2, 3)
    assert a1.get_status().queue_partition_key == "a"
    assert b1.get_status().queue_partition_key == "b"

    # The client takes its key from the workflow options.
    options: EnqueueOptions = {
        "workflow_name": get_dbos_func_name(partitioned_workflow),
        "queue_name": queue.name,
        "queue_partition_key": "a",
    }
    client_debouncer = DebouncerClient(client, options)
    c1: WorkflowHandle[int] = client_debouncer.debounce("kc", period, 5)
    c2: WorkflowHandle[int] = client_debouncer.debounce("kc", period, 6)
    assert c1.workflow_id == c2.workflow_id
    assert c1.get_result() == 6
    assert c1.get_status().queue_partition_key == "a"

    # On a plain queue, a key only scopes the debounce.
    plain = Debouncer.create(partitioned_workflow)
    with SetEnqueueOptions(queue_partition_key="p1"):
        p1 = plain.debounce("k", period, 7)
    with SetEnqueueOptions(queue_partition_key="p2"):
        p2 = plain.debounce("k", period, 8)
    assert p1.workflow_id != p2.workflow_id
    assert (p1.get_result(), p2.get_result()) == (7, 8)


def test_debounced_runs_respect_partition_limits(dbos: DBOS) -> None:
    started = {tag: threading.Event() for tag in ["a1", "a2", "b1"]}
    release = threading.Event()

    @DBOS.workflow()
    def blocking_workflow(tag: str) -> str:
        started[tag].set()
        release.wait()
        return tag

    queue = DBOS.register_queue("debounce_partition_limits", partition_concurrency=1)
    debouncer = Debouncer.create(blocking_workflow, queue=queue)
    handles = {}
    for partition, key, tag in [
        ("a", "k1", "a1"),
        ("a", "k2", "a2"),
        ("b", "k1", "b1"),
    ]:
        with SetEnqueueOptions(queue_partition_key=partition):
            handles[tag] = debouncer.debounce(key, 0.1, tag)

    # Once promoted, partition a runs one debounced workflow at a time, alongside partition b.
    assert started["b1"].wait(10)

    def one_running_in_a() -> None:
        statuses = sorted(handles[t].get_status().status for t in ["a1", "a2"])
        assert statuses == ["ENQUEUED", "PENDING"]

    retry_until_success(one_running_in_a)
    release.set()
    assert {t: h.get_result() for t, h in handles.items()} == {
        "a1": "a1",
        "a2": "a2",
        "b1": "b1",
    }


def test_debounce_configured_instance_methods(dbos: DBOS, client: DBOSClient) -> None:
    @DBOS.dbos_class("DebouncedCounter")
    class Counter(DBOSConfiguredInstance):
        def __init__(self, name: str) -> None:
            super().__init__(name)

        @DBOS.workflow()
        def add(self, x: int) -> str:
            return f"{self.config_name}:{x}"

    a, b = Counter("deb-a"), Counter("deb-b")
    queue = DBOS.register_queue("debounce_instances")
    debouncer = Debouncer.create(Counter.add, queue=queue)
    period = 2

    # A bounce stores no instance, and the same key on another instance is its own run.
    a1 = debouncer.debounce("k", period, a, 1)
    a2 = debouncer.debounce("k", period, a, 2)
    b1 = debouncer.debounce("k", period, b, 3)
    assert a1.workflow_id == a2.workflow_id
    assert b1.workflow_id != a1.workflow_id
    assert (a1.get_result(), b1.get_result()) == ("deb-a:2", "deb-b:3")

    # The client takes the instance from the workflow options.
    client_debouncer = DebouncerClient(
        client,
        {
            "workflow_name": get_dbos_func_name(Counter.add),
            "queue_name": queue.name,
            "class_name": "DebouncedCounter",
            "instance_name": "deb-b",
        },
    )
    c1: WorkflowHandle[str] = client_debouncer.debounce("kc", period, 4)
    c2: WorkflowHandle[str] = client_debouncer.debounce("kc", period, 5)
    assert c1.workflow_id == c2.workflow_id
    assert c1.get_result() == "deb-b:5"


def test_debounce_durable_object_methods(dbos: DBOS, client: DBOSClient) -> None:
    busy_started, release = threading.Event(), threading.Event()

    @DBOS.durable_object("DebouncedAgent")
    class Agent(DurableObject):
        @DBOS.workflow()
        def on_message(self, text: str) -> str:
            return f"{self.object_id}:{text}"

        @DBOS.workflow()
        def busy(self) -> None:
            busy_started.set()
            release.wait()

    mailbox = DBOS.register_queue("debounced_mailbox", partition_concurrency=1)
    debouncer = Debouncer.create(Agent.on_message, queue=mailbox)
    a, b = Agent.ref("a"), Agent.ref("b")
    period = 2

    # Occupy a's mailbox, so its debounced call waits its turn once promoted.
    with SetEnqueueOptions(queue_partition_key="a"):
        busy = mailbox.enqueue(a.busy)
    assert busy_started.wait(10)

    with SetEnqueueOptions(queue_partition_key="a"):
        a1 = debouncer.debounce("k", period, a, "1")
        a2 = debouncer.debounce("k", period, a, "2")
    with SetEnqueueOptions(queue_partition_key="b"):
        b1 = debouncer.debounce("k", period, b, "3")
    assert a1.workflow_id == a2.workflow_id
    assert b1.workflow_id != a1.workflow_id
    assert b1.get_result() == "b:3"
    status = a1.get_status()
    assert (status.object_name, status.object_id) == ("DebouncedAgent", "a")

    def waits_behind_busy() -> None:
        assert a1.get_status().status == "ENQUEUED"

    retry_until_success(waits_behind_busy)
    release.set()
    busy.get_result()
    assert a1.get_result() == "a:2"

    # The client takes the object from the workflow options.
    client_debouncer = DebouncerClient(
        client,
        {
            "workflow_name": get_dbos_func_name(Agent.on_message),
            "queue_name": mailbox.name,
            "queue_partition_key": "c",
            "object_name": "DebouncedAgent",
            "object_id": "c",
        },
    )
    c1: WorkflowHandle[str] = client_debouncer.debounce("kc", period, "4")
    c2: WorkflowHandle[str] = client_debouncer.debounce("kc", period, "5")
    assert c1.workflow_id == c2.workflow_id
    assert c1.get_result() == "c:5"


def test_debounce_identity_in_workflows(dbos: DBOS) -> None:
    @DBOS.durable_object("ReplayedAgent")
    class Agent(DurableObject):
        @DBOS.workflow()
        def on_message(self, text: str) -> str:
            return f"{self.object_id}:{text}"

    mailbox = DBOS.register_queue("replayed_mailbox", partition_concurrency=1)
    debouncer = Debouncer.create(Agent.on_message, queue=mailbox)

    @DBOS.workflow()
    def sender(text: str) -> str:
        with SetEnqueueOptions(queue_partition_key="r"):
            return debouncer.debounce("k", 2, Agent.ref("r"), text).workflow_id

    # A replay returns the recorded debounce rather than starting another run.
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        debounced_id = sender("1")
    assert reexecute_workflow_by_id(dbos, wfid).get_result() == debounced_id
    assert DBOS.retrieve_workflow(debounced_id).get_result() == "r:1"


@pytest.mark.asyncio
async def test_debounce_async_keeps_identity(dbos: DBOS) -> None:
    @DBOS.durable_object("AsyncAgent")
    class Agent(DurableObject):
        @DBOS.workflow()
        async def on_message(self, text: str) -> str:
            return f"{self.object_id}:{text}"

    mailbox = await DBOS.register_queue_async("async_mailbox", partition_concurrency=1)
    debouncer = Debouncer.create_async(Agent.on_message, queue=mailbox)

    # debounce_async keeps the ambient partition key across its thread hop.
    with SetEnqueueOptions(queue_partition_key="r"):
        h1 = await debouncer.debounce_async("k", 2, Agent.ref("r"), "1")
        h2 = await debouncer.debounce_async("k", 2, Agent.ref("r"), "2")
    assert h1.workflow_id == h2.workflow_id
    assert await h1.get_result() == "r:2"
    status = await h1.get_status()
    assert (status.queue_partition_key, status.object_id) == ("r", "r")


def test_debounce_never_moves_a_run(dbos: DBOS) -> None:
    @DBOS.workflow()
    def pinned_workflow(x: int) -> int:
        return x

    queue = DBOS.register_queue("debounce_backstop", partition_concurrency=1)
    debouncer = Debouncer.create(pinned_workflow, queue=queue)
    with SetEnqueueOptions(queue_partition_key="a"):
        holder = debouncer.debounce("k", 600, 1)

    # A holder with a matching ID in another partition is a conflict, never rewritten.
    ws = SystemSchema.workflow_status
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(ws)
            .where(ws.c.workflow_uuid == holder.workflow_id)
            .values(queue_partition_key="b")
        )
    with SetEnqueueOptions(queue_partition_key="a"):
        with pytest.raises(DBOSQueueDeduplicatedError):
            debouncer.debounce("k", 600, 2)
    status = holder.get_status()
    assert (status.status, status.queue_partition_key) == ("DELAYED", "b")
    DBOS.cancel_workflow(holder.workflow_id)


def _forget_step(dbos: DBOS, workflow_id: str, function_id: int) -> None:
    """Drop a step's record, as when the process dies after its effect and before its record."""
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.delete(SystemSchema.operation_outputs).where(
                SystemSchema.operation_outputs.c.workflow_uuid == workflow_id,
                SystemSchema.operation_outputs.c.function_id == function_id,
            )
        )


@pytest.mark.parametrize("workflow_id", [None, "pinned"])
@pytest.mark.parametrize("mode", ["sync", "async"])
def test_client_debounce_in_a_workflow_is_a_step(
    dbos: DBOS, client: DBOSClient, mode: str, workflow_id: Optional[str]
) -> None:
    runs = []

    @DBOS.workflow()
    def workflow(x: int) -> int:
        runs.append(x)
        return x

    @DBOS.step()
    def a_step() -> None:
        pass

    DBOS.register_queue("test-queue")
    options: EnqueueOptions = {
        "workflow_name": get_dbos_func_name(workflow),
        "queue_name": "test-queue",
    }
    if workflow_id is not None:
        options["workflow_id"] = workflow_id
    debouncer = DebouncerClient(client, options)

    @DBOS.workflow()
    def parent() -> str:
        handle: WorkflowHandle[int] = debouncer.debounce("key", 0.1, 1)
        a_step()
        return handle.workflow_id

    @DBOS.workflow()
    async def parent_async() -> str:
        handle: WorkflowHandleAsync[int] = await debouncer.debounce_async("key", 0.1, 1)
        a_step()
        return handle.workflow_id

    parent_handle = DBOS.start_workflow(parent if mode == "sync" else parent_async)
    parent_id = parent_handle.workflow_id
    child_id = cast(str, parent_handle.get_result())
    assert child_id == workflow_id or child_id == f"test-app:{parent_id}-1"
    assert [
        (s["function_id"], s["function_name"], s["child_workflow_id"])
        for s in DBOS.list_workflow_steps(parent_id)
    ] == [
        (1, "DBOSClient.debounce", child_id),
        (2, get_dbos_func_name(a_step), None),
    ]
    child_handle: WorkflowHandle[int] = DBOS.retrieve_workflow(child_id)
    assert child_handle.get_status().parent_workflow_id == parent_id
    assert child_handle.get_result() == 1

    # The debounced workflow has run and released its key, so only the record stops a replay from starting another.
    assert reexecute_workflow_by_id(dbos, parent_id).get_result() == child_id
    # Likewise if the parent died before the step was recorded.
    _forget_step(dbos, parent_id, 1)
    assert reexecute_workflow_by_id(dbos, parent_id).get_result() == child_id
    assert len(DBOS.list_workflows(name=get_dbos_func_name(workflow))) == 1
    assert runs == [1]


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_client_debounce_in_a_workflow_replays_its_error(
    dbos: DBOS, client: DBOSClient, mode: str
) -> None:
    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    DBOS.register_queue("test-queue")
    name = get_dbos_func_name(workflow)
    options: EnqueueOptions = {"workflow_name": name, "queue_name": "test-queue"}
    debouncer = DebouncerClient(client, options)

    @DBOS.workflow()
    def parent() -> None:
        debouncer.debounce("key", 0.1, 1)

    @DBOS.workflow()
    async def parent_async() -> None:
        await debouncer.debounce_async("key", 0.1, 1)

    # A workflow that is not debounced holds the key.
    holder: WorkflowHandle[int] = client.enqueue(
        {
            **options,
            "deduplication_id": debounce_deduplication_id(name, "key", _identity()),
            "delay_seconds": 1000000,
        },
        0,
    )
    parent_handle = DBOS.start_workflow(parent if mode == "sync" else parent_async)
    with pytest.raises(DBOSQueueDeduplicatedError) as first:
        parent_handle.get_result()

    # The key is free now, but the replay raises what the step recorded.
    DBOS.cancel_workflow(holder.workflow_id)
    with pytest.raises(DBOSQueueDeduplicatedError) as replayed:
        reexecute_workflow_by_id(dbos, parent_handle.workflow_id).get_result()
    assert str(replayed.value) == str(first.value)
    steps = DBOS.list_workflow_steps(parent_handle.workflow_id)
    assert [(s["function_name"], s["child_workflow_id"]) for s in steps] == [
        ("DBOSClient.debounce", None)
    ]
    assert len(DBOS.list_workflows(name=name)) == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_client_debounces_in_one_workflow(
    dbos: DBOS, client: DBOSClient, mode: str
) -> None:
    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    DBOS.register_queue("test-queue")
    debouncer = DebouncerClient(
        client,
        {"workflow_name": get_dbos_func_name(workflow), "queue_name": "test-queue"},
    )
    calls = [("a", 1), ("b", 2), ("a", 3)]

    @DBOS.workflow()
    def parent() -> list[str]:
        handles: list[WorkflowHandle[int]] = [
            debouncer.debounce(key, 1000000, x) for key, x in calls
        ]
        return [h.workflow_id for h in handles]

    @DBOS.workflow()
    async def parent_async() -> list[str]:
        # Started together, the first two still take their steps in call order.
        handles: list[WorkflowHandleAsync[int]] = list(
            await asyncio.gather(
                *(debouncer.debounce_async(k, 1000000, x) for k, x in calls[:2])
            )
        )
        handles.append(await debouncer.debounce_async("a", 1000000, 3))
        return [h.workflow_id for h in handles]

    parent_handle = DBOS.start_workflow(parent if mode == "sync" else parent_async)
    parent_id = parent_handle.workflow_id
    a, b = f"test-app:{parent_id}-1", f"test-app:{parent_id}-2"
    assert parent_handle.get_result() == [a, b, a]
    steps = DBOS.list_workflow_steps(parent_id)
    assert [(s["function_id"], s["child_workflow_id"]) for s in steps] == [
        (1, a),
        (2, b),
        (3, a),
    ]
    status = DBOS.retrieve_workflow(a).get_status()
    assert status.input is not None and status.input["args"] == (3,)

    # A replay extends nothing: it neither moves the delay nor puts back the first call's arguments.
    assert reexecute_workflow_by_id(dbos, parent_id).get_result() == [a, b, a]
    replayed = DBOS.retrieve_workflow(a).get_status()
    assert replayed.delay_until_epoch_ms == status.delay_until_epoch_ms
    assert replayed.input == status.input


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_client_debounce_in_a_step_is_not_a_step(
    dbos: DBOS, client: DBOSClient, mode: str
) -> None:
    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    DBOS.register_queue("test-queue")
    debouncer = DebouncerClient(
        client,
        {"workflow_name": get_dbos_func_name(workflow), "queue_name": "test-queue"},
    )

    @DBOS.step()
    def debounce_step() -> str:
        handle: WorkflowHandle[int] = debouncer.debounce("key", 0.1, 1)
        return handle.workflow_id

    @DBOS.step()
    async def debounce_step_async() -> str:
        handle: WorkflowHandleAsync[int] = await debouncer.debounce_async("key", 0.1, 1)
        return handle.workflow_id

    @DBOS.workflow()
    def parent() -> str:
        return debounce_step()

    @DBOS.workflow()
    async def parent_async() -> str:
        return await debounce_step_async()

    parent_handle = DBOS.start_workflow(parent if mode == "sync" else parent_async)
    child_id = cast(str, parent_handle.get_result())
    assert parent_handle.workflow_id not in child_id
    assert DBOS.retrieve_workflow(child_id).get_status().parent_workflow_id is None
    step = debounce_step if mode == "sync" else debounce_step_async
    assert [
        (s["function_name"], s["child_workflow_id"])
        for s in DBOS.list_workflow_steps(parent_handle.workflow_id)
    ] == [(get_dbos_func_name(step), None)]


@pytest.mark.parametrize("workflow_id", [None, "pinned"])
def test_client_debounce_step_run_again_leaves_later_debounces_alone(
    dbos: DBOS, client: DBOSClient, workflow_id: Optional[str]
) -> None:
    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    DBOS.register_queue("test-queue")
    options: EnqueueOptions = {
        "workflow_name": get_dbos_func_name(workflow),
        "queue_name": "test-queue",
    }
    other = DebouncerClient(client, {**options})
    if workflow_id is not None:
        options["workflow_id"] = workflow_id
    debouncer = DebouncerClient(client, options)

    @DBOS.workflow()
    def parent() -> str:
        handle: WorkflowHandle[int] = debouncer.debounce("key", 0.1, 1)
        return handle.workflow_id

    parent_handle = DBOS.start_workflow(parent)
    child_id = parent_handle.get_result()
    child_handle: WorkflowHandle[int] = DBOS.retrieve_workflow(child_id)
    assert child_handle.get_result() == 1

    # The step started its workflow, which ran, then crashed before it was recorded. The key now belongs to someone else.
    later: WorkflowHandle[int] = other.debounce("key", 1000000, 2)
    assert later.workflow_id != child_id
    before = later.get_status()
    _forget_step(dbos, parent_handle.workflow_id, 1)
    assert (
        reexecute_workflow_by_id(dbos, parent_handle.workflow_id).get_result()
        == child_id
    )
    after = later.get_status()
    assert after.delay_until_epoch_ms == before.delay_until_epoch_ms
    assert after.input == before.input
    assert len(DBOS.list_workflows(name=get_dbos_func_name(workflow))) == 2

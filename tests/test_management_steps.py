import contextlib
import threading
import uuid
from typing import Any, Dict, Iterator, List, Optional, Tuple

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import OperationalError

from dbos import DBOS, DBOSConfig, SetEnqueueOptions, SetWorkflowID, WorkflowHandle
from dbos._error import (
    DBOSAwaitedWorkflowCancelledError,
    DBOSNonExistentWorkflowsError,
)
from dbos._schemas.system_database import SystemSchema
from tests.conftest import (
    reexecute_workflow_by_id,
    retry_until_success,
    set_workflow_status,
    using_sqlite,
)

QUEUE = "management_steps_queue"


def _transient_error() -> OperationalError:
    return OperationalError(
        statement=None,
        params=None,
        orig=BaseException("Connection lost"),
        connection_invalidated=True,
    )


def _steps(wfid: str) -> List[Tuple[int, str]]:
    return [
        (s["function_id"], s["function_name"]) for s in DBOS.list_workflow_steps(wfid)
    ]


def _status(dbos: DBOS, wfid: str) -> Optional[str]:
    status = dbos._sys_db.get_workflow_status(wfid)
    return None if status is None else status["status"]


def _forks_of(dbos: DBOS, wfid: str) -> List[str]:
    with dbos._sys_db.engine.begin() as c:
        return list(
            c.execute(
                sa.select(SystemSchema.workflow_status.c.workflow_uuid).where(
                    SystemSchema.workflow_status.c.forked_from == wfid
                )
            ).scalars()
        )


def _fail_record_once(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, function_name: str
) -> None:
    """Make the step record of function_name fail once, inside the call's transaction."""
    original = dbos._sys_db._record_operation_result_txn
    armed = {"on": True}

    def record(*args: Any, **kwargs: Any) -> Any:
        if armed["on"] and args[0]["function_name"] == function_name:
            armed["on"] = False
            raise RuntimeError("crash before checkpoint commit")
        return original(*args, **kwargs)

    monkeypatch.setattr(dbos._sys_db, "_record_operation_result_txn", record)


def _recover(dbos: DBOS, wfid: str) -> Any:
    set_workflow_status(dbos._sys_db, wfid, "PENDING")
    handles = [h for h in DBOS._recover_pending_workflows() if h.workflow_id == wfid]
    assert len(handles) == 1
    return handles[0].get_result()


def _delayed(fn: Any) -> str:
    with SetEnqueueOptions(delay_seconds=3600):
        return DBOS.enqueue_workflow(QUEUE, fn).workflow_id


def test_fork_commits_with_its_step(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    @DBOS.step()
    def one() -> int:
        return 1

    @DBOS.workflow()
    def target() -> int:
        return one() + one()

    target_id = str(uuid.uuid4())
    with SetWorkflowID(target_id):
        assert target() == 2

    @DBOS.workflow()
    def forker() -> str:
        return DBOS.fork_workflow(target_id, 2).workflow_id

    _fail_record_once(dbos, monkeypatch, "DBOS.forkWorkflow")
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.start_workflow(forker)
    with pytest.raises(RuntimeError, match="crash before checkpoint commit"):
        handle.get_result()
    # The failed record rolled the fork back with it.
    assert _forks_of(dbos, target_id) == []
    assert _steps(wfid) == []

    fork_id = _recover(dbos, wfid)
    assert _forks_of(dbos, target_id) == [fork_id]
    assert _steps(wfid) == [(1, "DBOS.forkWorkflow"), (2, "DBOS.getStatus")]
    assert DBOS.retrieve_workflow(fork_id).get_result() == 2

    # A replay returns the recorded fork and forks nothing more.
    assert reexecute_workflow_by_id(dbos, wfid).get_result() == fork_id
    assert _forks_of(dbos, target_id) == [fork_id]


def test_resume_commits_with_its_step(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    DBOS.register_queue(QUEUE, polling_interval_sec=0.1)
    runs = {"n": 0}

    @DBOS.workflow()
    def target() -> str:
        runs["n"] += 1
        return "done"

    target_id = _delayed(target)
    DBOS.cancel_workflow(target_id)
    assert _status(dbos, target_id) == "CANCELLED"

    @DBOS.workflow()
    def resumer() -> None:
        DBOS.resume_workflow(target_id)

    _fail_record_once(dbos, monkeypatch, "DBOS.resumeWorkflow")
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.start_workflow(resumer)
    with pytest.raises(RuntimeError, match="crash before checkpoint commit"):
        handle.get_result()
    assert _status(dbos, target_id) == "CANCELLED"

    _recover(dbos, wfid)
    assert DBOS.retrieve_workflow(target_id).get_result() == "done"
    assert _steps(wfid) == [(1, "DBOS.resumeWorkflow")]
    assert runs["n"] == 1

    # A replay does not resume the target again.
    DBOS.cancel_workflow(target_id)
    reexecute_workflow_by_id(dbos, wfid).get_result()
    assert _status(dbos, target_id) == "SUCCESS"
    assert runs["n"] == 1


def test_cancel_commits_with_its_step(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    DBOS.register_queue(QUEUE)

    @DBOS.workflow()
    def target() -> None:
        pass

    target_id = _delayed(target)

    @DBOS.workflow()
    def canceller() -> None:
        DBOS.cancel_workflow(target_id)

    _fail_record_once(dbos, monkeypatch, "DBOS.cancelWorkflow")
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.start_workflow(canceller)
    with pytest.raises(RuntimeError, match="crash before checkpoint commit"):
        handle.get_result()
    assert _status(dbos, target_id) == "DELAYED"

    _recover(dbos, wfid)
    assert _status(dbos, target_id) == "CANCELLED"
    assert _steps(wfid) == [(1, "DBOS.cancelWorkflow")]


@pytest.mark.parametrize("operation", ["fork", "rewind"])
def test_transient_error_in_the_transaction_is_retried(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
    skip_with_sharding: None,
) -> None:
    @DBOS.workflow()
    def target() -> str:
        return "target"

    target_id = str(uuid.uuid4())
    with SetWorkflowID(target_id):
        assert target() == "target"

    method = "fork_workflow" if operation == "fork" else "rewind_workflow"
    original = getattr(dbos._sys_db, method)
    calls = {"n": 0}

    # Fails after the work ran on the step's connection, so the retry must find it rolled back.
    def flaky(*args: Any, **kwargs: Any) -> Any:
        result = original(*args, **kwargs)
        calls["n"] += 1
        if calls["n"] == 1:
            raise _transient_error()
        return result

    monkeypatch.setattr(dbos._sys_db, method, flaky)

    @DBOS.workflow()
    def manager() -> str:
        if operation == "fork":
            return DBOS.fork_workflow(target_id, 1).workflow_id
        return DBOS.rewind_workflow(target_id).workflow_id

    handle = DBOS.start_workflow(manager)
    result_id = handle.get_result()
    assert calls["n"] == 2
    steps = DBOS.list_workflow_steps(handle.workflow_id)
    assert steps[0]["function_name"] == (
        "DBOS.forkWorkflow" if operation == "fork" else "DBOS.rewindWorkflow"
    )
    assert steps[0]["error"] is None
    if operation == "fork":
        assert _forks_of(dbos, target_id) == [result_id]
    assert DBOS.retrieve_workflow(result_id).get_result() == "target"


def test_cascade_cancel_from_a_workflow(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    release = threading.Event()
    root, child_a, child_b, grandchild = (str(uuid.uuid4()) for _ in range(4))
    started = {wfid: threading.Event() for wfid in (root, child_a, child_b, grandchild)}

    @DBOS.step()
    def wait() -> None:
        assert release.wait(30)

    @DBOS.workflow()
    def node(children: List[str]) -> None:
        for child in children:
            with SetWorkflowID(child):
                DBOS.start_workflow(node, [grandchild] if child == child_a else [])
        started[DBOS.workflow_id or ""].set()
        wait()

    @DBOS.workflow()
    def canceller() -> None:
        DBOS.cancel_workflow(root, cancel_children=True)

    try:
        with SetWorkflowID(root):
            DBOS.start_workflow(node, [child_a, child_b])
        for event in started.values():
            assert event.wait(10)

        # The cascade is one transaction: a failure reading the last level undoes the levels above.
        original = dbos._sys_db._direct_children_txn

        def failing(c: sa.Connection, ids: List[str]) -> List[str]:
            if ids == [grandchild]:
                raise RuntimeError("children read failed")
            return original(c, ids)

        with monkeypatch.context() as m:
            m.setattr(dbos._sys_db, "_direct_children_txn", failing)
            with pytest.raises(RuntimeError, match="children read failed"):
                DBOS.cancel_workflow(root, cancel_children=True)
        for wfid in started:
            assert _status(dbos, wfid) == "PENDING"

        handle = DBOS.start_workflow(canceller)
        handle.get_result()
        for wfid in started:
            assert _status(dbos, wfid) == "CANCELLED"
        assert _steps(handle.workflow_id) == [(1, "DBOS.cancelWorkflow")]
    finally:
        release.set()


@pytest.mark.parametrize("action", ["resume", "delete"])
@pytest.mark.parametrize("where", ["workflow", "step"])
def test_workflow_cannot_target_itself(dbos: DBOS, action: str, where: str) -> None:
    calls = {"n": 0}

    def act(wfid: str) -> None:
        if action == "resume":
            DBOS.resume_workflow(wfid)
        else:
            DBOS.delete_workflow(wfid)

    @DBOS.step()
    def in_step() -> str:
        try:
            act(DBOS.workflow_id or "")
        except ValueError as e:
            return str(e)
        return "allowed"

    @DBOS.workflow()
    def self_targeting() -> str:
        calls["n"] += 1
        wfid = DBOS.workflow_id or ""
        owner = dbos._sys_db.get_workflow_owner(wfid)
        if where == "step":
            message = in_step()
        else:
            try:
                act(wfid)
                message = "allowed"
            except ValueError as e:
                message = str(e)
        # Neither the status nor the ownership changed.
        assert _status(dbos, wfid) == "PENDING"
        assert dbos._sys_db.get_workflow_owner(wfid) == owner
        return message

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        message = DBOS.start_workflow(self_targeting).get_result()
    assert message == f"Workflow {wfid} cannot {action} itself"
    assert _status(dbos, wfid) == "SUCCESS"
    steps = DBOS.list_workflow_steps(wfid)
    assert len(steps) == 1
    if where == "workflow":
        # The refusal is the step's recorded answer.
        assert isinstance(steps[0]["error"], ValueError)
    else:
        assert steps[0]["output"] == message

    # A replay re-raises the recorded refusal without calling the operation again.
    method = {"resume": "resume_workflows", "delete": "delete_workflows"}[action]
    original = getattr(dbos._sys_db, method)
    replayed = {"n": 0}

    def counting(*args: Any, **kwargs: Any) -> Any:
        replayed["n"] += 1
        return original(*args, **kwargs)

    setattr(dbos._sys_db, method, counting)
    try:
        assert reexecute_workflow_by_id(dbos, wfid).get_result() == message
    finally:
        delattr(dbos._sys_db, method)
    assert replayed["n"] == 0
    assert calls["n"] == 2


@pytest.mark.asyncio
async def test_async_workflow_cannot_target_itself(dbos: DBOS) -> None:
    @DBOS.workflow()
    async def self_targeting() -> List[str]:
        wfid = DBOS.workflow_id or ""
        messages = []
        for call in (
            lambda: DBOS.resume_workflow_async(wfid),
            lambda: DBOS.delete_workflows_async([wfid]),
        ):
            try:
                await call()
            except ValueError as e:
                messages.append(str(e))
        return messages

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await DBOS.start_workflow_async(self_targeting)
    assert await handle.get_result() == [
        f"Workflow {wfid} cannot resume itself",
        f"Workflow {wfid} cannot delete itself",
    ]
    steps = await DBOS.list_workflow_steps_async(wfid)
    assert [s["function_name"] for s in steps] == [
        "DBOS.resumeWorkflow",
        "DBOS.deleteWorkflow",
    ]
    assert all(isinstance(s["error"], ValueError) for s in steps)


@pytest.mark.parametrize("action", ["delete"])
def test_cascade_cannot_reach_the_caller(
    dbos: DBOS, action: str, skip_with_sharding: None
) -> None:
    release = threading.Event()
    sibling_started = threading.Event()
    root, sibling, caller = (str(uuid.uuid4()) for _ in range(3))

    @DBOS.step()
    def wait() -> None:
        assert release.wait(30)

    @DBOS.workflow()
    def sibling_workflow() -> str:
        sibling_started.set()
        wait()
        return "sibling"

    @DBOS.workflow()
    def caller_workflow() -> str:
        try:
            if action == "cancel":
                DBOS.cancel_workflow(root, cancel_children=True)
            else:
                DBOS.delete_workflow(root, delete_children=True)
        except ValueError as e:
            message = str(e)
        else:
            message = "allowed"
        # Nothing in the tree changed.
        for wfid in (root, sibling, caller):
            assert _status(dbos, wfid) == "PENDING"
        return message

    @DBOS.workflow()
    def root_workflow() -> str:
        with SetWorkflowID(sibling):
            sibling_handle = DBOS.start_workflow(sibling_workflow)
        assert sibling_started.wait(10)
        with SetWorkflowID(caller):
            message = DBOS.start_workflow(caller_workflow).get_result()
        release.set()
        assert sibling_handle.get_result() == "sibling"
        return message

    try:
        with SetWorkflowID(root):
            message = DBOS.start_workflow(root_workflow).get_result()
    finally:
        release.set()
    assert message == (
        f"Workflow {caller} cannot {action} itself: the cascade from an ancestor "
        "reaches it"
    )
    for wfid in (root, sibling, caller):
        assert _status(dbos, wfid) == "SUCCESS"
    steps = DBOS.list_workflow_steps(caller)
    assert [s["function_name"] for s in steps] == [
        "DBOS.cancelWorkflow" if action == "cancel" else "DBOS.deleteWorkflow"
    ]
    assert isinstance(steps[0]["error"], ValueError)


@pytest.mark.parametrize("where", ["workflow", "step"])
def test_workflow_cancels_itself(
    dbos: DBOS, where: str, skip_with_sharding: None
) -> None:
    after = {"ran": False}

    @DBOS.step()
    def in_step() -> None:
        DBOS.cancel_workflow(DBOS.workflow_id or "")

    @DBOS.workflow()
    def self_cancelling() -> str:
        if where == "step":
            in_step()
        else:
            DBOS.cancel_workflow(DBOS.workflow_id or "")
        after["ran"] = True
        return "finished"

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.start_workflow(self_cancelling)
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        handle.get_result()
    assert _status(dbos, wfid) == "CANCELLED"
    assert dbos._sys_db.get_workflow_owner(wfid) is None
    assert not after["ran"]
    if where == "workflow":
        # Recorded in the cancel's own transaction, ahead of the cancel.
        steps = DBOS.list_workflow_steps(wfid)
        assert [(s["function_name"], s["error"]) for s in steps] == [
            ("DBOS.cancelWorkflow", None)
        ]


@pytest.mark.asyncio
async def test_async_workflow_cancels_itself(
    dbos: DBOS, skip_with_sharding: None
) -> None:
    after = {"ran": False}

    @DBOS.workflow()
    async def self_cancelling() -> str:
        await DBOS.cancel_workflows_async([DBOS.workflow_id or ""])
        after["ran"] = True
        return "finished"

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await DBOS.start_workflow_async(self_cancelling)
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        await handle.get_result()
    assert _status(dbos, wfid) == "CANCELLED"
    assert not after["ran"]
    steps = await DBOS.list_workflow_steps_async(wfid)
    assert [s["function_name"] for s in steps] == ["DBOS.cancelWorkflow"]


def test_cascade_cancel_reaches_the_caller(
    dbos: DBOS, skip_with_sharding: None
) -> None:
    release = threading.Event()
    sibling_started = threading.Event()
    root, sibling, caller = (str(uuid.uuid4()) for _ in range(3))
    after = {"ran": False}

    @DBOS.step()
    def wait() -> None:
        assert release.wait(30)

    @DBOS.workflow()
    def sibling_workflow() -> str:
        sibling_started.set()
        wait()
        return "sibling"

    @DBOS.workflow()
    def caller_workflow() -> str:
        DBOS.cancel_workflow(root, cancel_children=True)
        after["ran"] = True
        return "caller"

    @DBOS.workflow()
    def root_workflow() -> None:
        with SetWorkflowID(sibling):
            DBOS.start_workflow(sibling_workflow)
        assert sibling_started.wait(10)
        with SetWorkflowID(caller):
            DBOS.start_workflow(caller_workflow)
        wait()

    try:
        with SetWorkflowID(root):
            root_handle = DBOS.start_workflow(root_workflow)
        # The root starts the caller, so it may not exist yet.
        caller_handle: WorkflowHandle[str] = retry_until_success(
            lambda: DBOS.retrieve_workflow(caller), interval=0.1, max_attempts=100
        )
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            caller_handle.get_result()
    finally:
        release.set()
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        root_handle.get_result()
    # The whole tree, the caller included, was cancelled in the caller's step.
    for wfid in (root, sibling, caller):
        assert _status(dbos, wfid) == "CANCELLED"
    assert not after["ran"]
    assert [s["function_name"] for s in DBOS.list_workflow_steps(caller)] == [
        "DBOS.cancelWorkflow"
    ]


def test_update_missing_workflow_attributes_is_recorded(dbos: DBOS) -> None:
    missing_id = str(uuid.uuid4())

    @DBOS.workflow()
    def updater() -> str:
        try:
            DBOS.update_workflow_attributes(missing_id, {"a": 1})
        except DBOSNonExistentWorkflowsError:
            return "missing"
        return "updated"

    @DBOS.workflow()
    def target() -> None:
        pass

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert DBOS.start_workflow(updater).get_result() == "missing"
    steps = DBOS.list_workflow_steps(wfid)
    assert [s["function_name"] for s in steps] == ["DBOS.updateWorkflowAttributes"]
    assert isinstance(steps[0]["error"], DBOSNonExistentWorkflowsError)

    # Once the workflow exists, a replay still re-raises the recorded error.
    with SetWorkflowID(missing_id):
        target()
    assert reexecute_workflow_by_id(dbos, wfid).get_result() == "missing"
    status = DBOS.get_workflow_status(missing_id)
    assert status is not None and status.attributes is None


def _management_workflow(dbos: DBOS) -> Tuple[Any, Any]:
    """A workflow making every write management call, and the workflows it targets."""

    @DBOS.step()
    def one() -> int:
        return 1

    @DBOS.workflow()
    def target() -> int:
        return one()

    def done() -> str:
        wfid = str(uuid.uuid4())
        with SetWorkflowID(wfid):
            target()
        return wfid

    def ids() -> Dict[str, str]:
        delayed = _delayed(target)
        cancelled = _delayed(target)
        DBOS.cancel_workflow(cancelled)
        return {
            "delayed": delayed,
            "cancelled": cancelled,
            "forked": done(),
            "rewound": done(),
            "deleted": done(),
            "queue": f"q-{uuid.uuid4()}",
        }

    @DBOS.workflow()
    def manager(t: Dict[str, str]) -> None:
        DBOS.register_queue(t["queue"])
        DBOS.set_workflow_delay(t["delayed"], delay_seconds=7200)
        DBOS.update_workflow_attributes(t["delayed"], {"k": "v"})
        DBOS.cancel_workflow(t["delayed"])
        DBOS.resume_workflow(t["cancelled"])
        DBOS.cancel_workflows([t["cancelled"]])
        DBOS.resume_workflows([t["cancelled"]])
        DBOS.fork_workflow(t["forked"], 2)
        DBOS.rewind_workflow(t["rewound"])
        DBOS.delete_workflows([t["deleted"]])
        DBOS.delete_queue(t["queue"])

    @DBOS.workflow()
    async def manager_async(t: Dict[str, str]) -> None:
        await DBOS.register_queue_async(t["queue"])
        await DBOS.set_workflow_delay_async(t["delayed"], delay_seconds=7200)
        await DBOS.update_workflow_attributes_async(t["delayed"], {"k": "v"})
        await DBOS.cancel_workflow_async(t["delayed"])
        await DBOS.resume_workflow_async(t["cancelled"])
        await DBOS.cancel_workflows_async([t["cancelled"]])
        await DBOS.resume_workflows_async([t["cancelled"]])
        await DBOS.fork_workflow_async(t["forked"], 2)
        await DBOS.rewind_workflow_async(t["rewound"])
        await DBOS.delete_workflow_async(t["deleted"])
        await DBOS.delete_queue_async(t["queue"])

    return (lambda: (manager, ids())), (lambda: (manager_async, ids()))


# The step IDs and names these calls record, which workflow histories depend on.
PINNED_STEPS = [
    (1, "DBOS.registerQueue"),
    (2, "DBOS.setWorkflowDelay"),
    (3, "DBOS.updateWorkflowAttributes"),
    (4, "DBOS.cancelWorkflow"),
    (5, "DBOS.resumeWorkflow"),
    (6, "DBOS.cancelWorkflow"),
    (7, "DBOS.resumeWorkflow"),
    (8, "DBOS.forkWorkflow"),
    (9, "DBOS.getStatus"),
    (10, "DBOS.rewindWorkflow"),
    (11, "DBOS.deleteWorkflow"),
    (12, "DBOS.deleteQueue"),
]


@pytest.mark.parametrize("variant", ["sync", "async"])
def test_management_step_ids_and_names(dbos: DBOS, variant: str) -> None:
    DBOS.register_queue(QUEUE)
    sync_setup, async_setup = _management_workflow(dbos)
    manager, targets = (sync_setup if variant == "sync" else async_setup)()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        DBOS.start_workflow(manager, targets).get_result()
    steps = DBOS.list_workflow_steps(wfid)
    assert [(s["function_id"], s["function_name"]) for s in steps] == PINNED_STEPS
    assert all(s["error"] is None for s in steps)
    # Every call but the queue registration, the fork and its status read returns None.
    returning = ("DBOS.registerQueue", "DBOS.forkWorkflow", "DBOS.getStatus")
    assert all(
        s["output"] is None for s in steps if s["function_name"] not in returning
    )
    assert len(_forks_of(dbos, targets["forked"])) == 1

    # A replay performs none of them again.
    assert reexecute_workflow_by_id(dbos, wfid).get_result() is None
    assert _steps(wfid) == PINNED_STEPS
    assert len(_forks_of(dbos, targets["forked"])) == 1


@pytest.mark.parametrize("variant", ["sync", "async"])
def test_management_calls_open_no_second_transaction(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    """A call holding its step's transaction must do all its reads on that connection:
    a second checkout from the pool can wait forever once every connection is held."""
    DBOS.register_queue(QUEUE)
    sync_setup, async_setup = _management_workflow(dbos)
    manager, targets = (sync_setup if variant == "sync" else async_setup)()

    engine = dbos._sys_db.engine
    real_begin = engine.begin
    depth = threading.local()
    nested: List[str] = []

    @contextlib.contextmanager
    def begin(*args: Any, **kwargs: Any) -> Iterator[sa.Connection]:
        if getattr(depth, "n", 0) > 0:
            nested.append(threading.current_thread().name)
        depth.n = getattr(depth, "n", 0) + 1
        try:
            with real_begin(*args, **kwargs) as c:
                yield c
        finally:
            depth.n -= 1

    monkeypatch.setattr(engine, "begin", begin)
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        DBOS.start_workflow(manager, targets).get_result()
    assert _steps(wfid) == PINNED_STEPS
    assert nested == []


def test_concurrent_register_queue_with_a_small_pool(
    config: DBOSConfig, cleanup_test_databases: None
) -> None:
    """As many workflows as pool connections register queues at once, each holding a
    connection for its step: none may need a second one."""
    if using_sqlite():
        pytest.skip("the system database pool size applies to Postgres")
    DBOS.destroy(destroy_registry=True)
    pool_size = 2
    DBOS(config={**config, "sys_db_pool_size": pool_size})

    @DBOS.workflow()
    def registrar(name: str) -> str:
        return DBOS.register_queue(name).name

    DBOS.launch()
    try:
        names = [f"small_pool_{uuid.uuid4().hex[:8]}" for _ in range(pool_size)]
        results: Dict[str, str] = {}

        def run(name: str) -> None:
            results[name] = DBOS.start_workflow(registrar, name).get_result()

        threads = [threading.Thread(target=run, args=(n,)) for n in names]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        assert not any(t.is_alive() for t in threads), "register_queue hung"
        assert results == {n: n for n in names}
    finally:
        DBOS.destroy(destroy_registry=True)

import asyncio
import contextlib
import threading
import uuid
from typing import Any, Dict, Iterator, List, Optional, Tuple

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.exc import OperationalError

from dbos import DBOS, DBOSConfig, SetEnqueueOptions, SetWorkflowID
from dbos import _dbos as dbos_module
from dbos._error import (
    DBOSAwaitedWorkflowCancelledError,
    DBOSNonExistentWorkflowsError,
    DBOSUnexpectedStepError,
    DBOSWorkflowArchiveNotConfiguredError,
)
from dbos._schemas.system_database import SystemSchema
from dbos._workflow_archive import read_archived_workflow
from tests.conftest import reexecute_workflow_by_id, set_workflow_status, using_sqlite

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


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_fork_commits_with_its_step(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, mode: str, skip_with_sharding: None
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

    @DBOS.workflow()
    async def forker_async() -> str:
        return (await DBOS.fork_workflow_async(target_id, 2)).workflow_id

    _fail_record_once(dbos, monkeypatch, "DBOS.forkWorkflow")
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.start_workflow(forker if mode == "sync" else forker_async)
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

    # A replay returns the recorded resume without resuming the target again.
    original = dbos._sys_db.resume_workflows
    replayed = {"n": 0}

    def counting(*args: Any, **kwargs: Any) -> Any:
        replayed["n"] += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(dbos._sys_db, "resume_workflows", counting)
    reexecute_workflow_by_id(dbos, wfid).get_result()
    assert replayed["n"] == 0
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


def test_a_lost_commit_acknowledgement_replays_the_recorded_step(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    """The fork and its step commit, then the connection drops before the commit is
    acknowledged: the retry finds the recorded step and returns it, forking once."""

    @DBOS.workflow()
    def target() -> str:
        return "target"

    target_id = str(uuid.uuid4())
    with SetWorkflowID(target_id):
        assert target() == "target"

    original_record = dbos._sys_db._record_operation_result_txn
    recorded = threading.local()
    fired = {"n": 0}

    def record(*args: Any, **kwargs: Any) -> Any:
        if args[0]["function_name"] == "DBOS.forkWorkflow":
            recorded.fork = True
        return original_record(*args, **kwargs)

    engine = dbos._sys_db.engine
    real_begin = engine.begin

    @contextlib.contextmanager
    def begin(*args: Any, **kwargs: Any) -> Iterator[sa.Connection]:
        recorded.fork = False
        with real_begin(*args, **kwargs) as c:
            yield c
        # Committed: lose the acknowledgement once.
        if getattr(recorded, "fork", False) and fired["n"] == 0:
            fired["n"] += 1
            raise _transient_error()

    monkeypatch.setattr(dbos._sys_db, "_record_operation_result_txn", record)
    monkeypatch.setattr(engine, "begin", begin)

    @DBOS.workflow()
    def forker() -> str:
        return DBOS.fork_workflow(target_id, 1).workflow_id

    handle = DBOS.start_workflow(forker)
    fork_id = handle.get_result()
    assert fired["n"] == 1
    assert _forks_of(dbos, target_id) == [fork_id]
    steps = DBOS.list_workflow_steps(handle.workflow_id)
    assert steps[0]["function_name"] == "DBOS.forkWorkflow"
    assert steps[0]["error"] is None
    assert DBOS.retrieve_workflow(fork_id).get_result() == "target"


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_a_failing_before_hook_is_recorded_and_replayed(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Work run ahead of the step's transaction (here the archive read, which fails with
    no archive configured) is the step's recorded error; a replay re-raises it unrun."""
    reads = {"n": 0}

    def counting(*args: Any, **kwargs: Any) -> Any:
        reads["n"] += 1
        return read_archived_workflow(*args, **kwargs)

    monkeypatch.setattr(dbos_module, "read_archived_workflow", counting)

    @DBOS.workflow()
    def importer() -> str:
        try:
            DBOS.import_archived_workflow("never-archived", 1)
        except DBOSWorkflowArchiveNotConfiguredError as e:
            return type(e).__name__
        return "imported"

    @DBOS.workflow()
    async def importer_async() -> str:
        try:
            await DBOS.import_archived_workflow_async("never-archived", 1)
        except DBOSWorkflowArchiveNotConfiguredError as e:
            return type(e).__name__
        return "imported"

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.start_workflow(importer if mode == "sync" else importer_async)
    assert handle.get_result() == "DBOSWorkflowArchiveNotConfiguredError"
    assert reads["n"] == 1
    steps = DBOS.list_workflow_steps(wfid)
    assert [s["function_name"] for s in steps] == ["DBOS.importArchivedWorkflow"]
    assert isinstance(steps[0]["error"], DBOSWorkflowArchiveNotConfiguredError)

    result = reexecute_workflow_by_id(dbos, wfid).get_result()
    assert result == "DBOSWorkflowArchiveNotConfiguredError"
    assert reads["n"] == 1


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


@pytest.mark.parametrize("action", ["cancel", "resume", "delete"])
@pytest.mark.parametrize("where", ["workflow", "step"])
def test_workflow_cannot_target_itself(dbos: DBOS, action: str, where: str) -> None:
    calls = {"n": 0}

    def act(wfid: str) -> None:
        if action == "cancel":
            DBOS.cancel_workflow(wfid)
        elif action == "resume":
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
    method = {
        "cancel": "cancel_workflows",
        "resume": "resume_workflows",
        "delete": "delete_workflows",
    }[action]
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
            lambda: DBOS.cancel_workflows_async([wfid]),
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
        f"Workflow {wfid} cannot cancel itself",
        f"Workflow {wfid} cannot resume itself",
        f"Workflow {wfid} cannot delete itself",
    ]
    steps = await DBOS.list_workflow_steps_async(wfid)
    assert [s["function_name"] for s in steps] == [
        "DBOS.cancelWorkflow",
        "DBOS.resumeWorkflow",
        "DBOS.deleteWorkflow",
    ]
    assert all(isinstance(s["error"], ValueError) for s in steps)


@pytest.mark.parametrize("action", ["cancel", "delete"])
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

    # Counts real pool checkouts, so a second connection through begin() or connect() shows.
    engine = dbos._sys_db.engine
    held = threading.local()
    nested: List[str] = []

    def on_checkout(*_: Any) -> None:
        if getattr(held, "in_step", False):
            if getattr(held, "n", 0) > 0:
                nested.append(threading.current_thread().name)
            held.n = getattr(held, "n", 0) + 1

    def on_checkin(*_: Any) -> None:
        if getattr(held, "in_step", False):
            held.n = max(getattr(held, "n", 0) - 1, 0)

    real_call = dbos._sys_db.call_txn_as_step

    def call_txn_as_step(*args: Any, **kwargs: Any) -> Any:
        held.in_step, held.n = True, 0
        try:
            return real_call(*args, **kwargs)
        finally:
            held.in_step = False

    monkeypatch.setattr(dbos._sys_db, "call_txn_as_step", call_txn_as_step)
    event.listen(engine, "checkout", on_checkout)
    event.listen(engine, "checkin", on_checkin)
    try:
        wfid = str(uuid.uuid4())
        with SetWorkflowID(wfid):
            DBOS.start_workflow(manager, targets).get_result()
    finally:
        event.remove(engine, "checkout", on_checkout)
        event.remove(engine, "checkin", on_checkin)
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

        # Daemon, so a hang fails the test without blocking pytest's exit.
        threads = [threading.Thread(target=run, args=(n,), daemon=True) for n in names]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        assert not any(t.is_alive() for t in threads), "register_queue hung"
        assert results == {n: n for n in names}
    finally:
        DBOS.destroy(destroy_registry=True)


@pytest.mark.parametrize("how", ["handle", "retrieved", "direct"])
def test_child_result_replays_after_child_is_deleted(dbos: DBOS, how: str) -> None:
    child_id = str(uuid.uuid4())

    @DBOS.workflow()
    def child() -> str:
        return "child result"

    @DBOS.workflow()
    def parent() -> str:
        with SetWorkflowID(child_id):
            if how == "direct":
                return child()
            handle = DBOS.start_workflow(child)
        if how == "retrieved":
            handle = DBOS.retrieve_workflow(child_id)
        return handle.get_result()

    handle = DBOS.start_workflow(parent)
    assert handle.get_result() == "child result"
    steps = _steps(handle.workflow_id)
    assert steps[-1][1] == "DBOS.getResult"

    # As retention does once the child is old enough, even while its parent still runs.
    DBOS.delete_workflow(child_id)
    forked = DBOS.fork_workflow(handle.workflow_id, len(steps) + 1)
    waiter = threading.Thread(target=forked.get_result, daemon=True)
    waiter.start()
    waiter.join(timeout=10)
    assert not waiter.is_alive(), "the replay waits for a child that is gone"
    assert forked.get_result() == "child result"
    assert _steps(forked.workflow_id) == steps


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["handle", "retrieved", "direct"])
async def test_child_result_replays_after_child_is_deleted_async(
    dbos: DBOS, how: str
) -> None:
    child_id = str(uuid.uuid4())

    @DBOS.workflow()
    async def child() -> str:
        return "child result"

    @DBOS.workflow()
    async def parent() -> str:
        with SetWorkflowID(child_id):
            if how == "direct":
                return await child()
            handle = await DBOS.start_workflow_async(child)
        if how == "retrieved":
            handle = await DBOS.retrieve_workflow_async(child_id)
        return await handle.get_result()

    handle = await DBOS.start_workflow_async(parent)
    assert await handle.get_result() == "child result"
    steps = await DBOS.list_workflow_steps_async(handle.workflow_id)
    assert steps[-1]["function_name"] == "DBOS.getResult"

    await DBOS.delete_workflow_async(child_id)
    forked = await DBOS.fork_workflow_async(handle.workflow_id, len(steps) + 1)
    assert await asyncio.wait_for(forked.get_result(), 10) == "child result"


def test_get_result_replays_the_recorded_error(dbos: DBOS) -> None:
    child_id = str(uuid.uuid4())

    @DBOS.workflow()
    def child() -> str:
        DBOS.recv("go", timeout_seconds=60)
        return "late result"

    @DBOS.workflow()
    def parent() -> str:
        with SetWorkflowID(child_id):
            handle = DBOS.start_workflow(child)
        DBOS.cancel_workflow(child_id)
        try:
            return handle.get_result()
        except DBOSAwaitedWorkflowCancelledError:
            return "cancelled"

    handle = DBOS.start_workflow(parent)
    assert handle.get_result() == "cancelled"
    steps = _steps(handle.workflow_id)

    # The child now succeeds, but the parent already saw it cancelled.
    DBOS.send(child_id, "now", "go")
    late: Any = DBOS.resume_workflow(child_id).get_result()
    assert late == "late result"
    forked = DBOS.fork_workflow(handle.workflow_id, len(steps) + 1)
    assert forked.get_result() == "cancelled"


@pytest.mark.asyncio
async def test_concurrent_get_results_replay_in_call_order(dbos: DBOS) -> None:
    ids = [str(uuid.uuid4()), str(uuid.uuid4())]

    @DBOS.workflow()
    async def child(name: str, seconds: float) -> str:
        await asyncio.sleep(seconds)
        return name

    @DBOS.workflow()
    async def parent() -> List[str]:
        handles = []
        for child_id, name, seconds in zip(ids, ["slow", "fast"], [1.0, 0.0]):
            with SetWorkflowID(child_id):
                handles.append(await DBOS.start_workflow_async(child, name, seconds))
        return list(await asyncio.gather(*[h.get_result() for h in handles]))

    handle = await DBOS.start_workflow_async(parent)
    assert await handle.get_result() == ["slow", "fast"]
    steps = await DBOS.list_workflow_steps_async(handle.workflow_id)
    assert [s["child_workflow_id"] for s in steps[2:]] == ids

    for child_id in ids:
        await DBOS.delete_workflow_async(child_id)
    forked = await DBOS.fork_workflow_async(handle.workflow_id, len(steps) + 1)
    assert await asyncio.wait_for(forked.get_result(), 10) == ["slow", "fast"]


def test_get_result_refuses_another_childs_record(dbos: DBOS) -> None:
    @DBOS.workflow()
    def child(name: str) -> str:
        return name

    @DBOS.workflow()
    def parent() -> List[str]:
        handles = [DBOS.start_workflow(child, name) for name in ("a", "b")]
        return [h.get_result() for h in handles]

    handle = DBOS.start_workflow(parent)
    assert handle.get_result() == ["a", "b"]

    # Concurrent waits used to be recorded in completion order, so an old history can hold them swapped.
    oo = SystemSchema.operation_outputs
    with dbos._sys_db.engine.begin() as c:
        for old, new in ((3, 99), (4, 3), (99, 4)):
            c.execute(
                sa.update(oo)
                .where(
                    oo.c.workflow_uuid == handle.workflow_id, oo.c.function_id == old
                )
                .values(function_id=new)
            )
    forked = DBOS.fork_workflow(handle.workflow_id, 5)
    with pytest.raises(DBOSUnexpectedStepError):
        forked.get_result()

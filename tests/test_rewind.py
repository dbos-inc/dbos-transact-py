import asyncio
import contextlib
import threading
import time
import uuid
from typing import Any, AsyncIterator, Callable, Dict, Iterator, List, Optional
from unittest.mock import MagicMock

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import OperationalError

from dbos import (
    DBOS,
    AsyncSQLAlchemyDatasource,
    DBOSClient,
    DBOSConfig,
    SetEnqueueOptions,
    SetWorkflowID,
    SQLAlchemyDatasource,
)
from dbos import _workflow_commands as workflow_commands
from dbos._datasource import _checkpoint_id
from dbos._error import (
    DBOSAwaitedWorkflowCancelledError,
    DBOSException,
    DBOSNonExistentWorkflowError,
)
from dbos._schemas.system_database import SystemSchema
from dbos._serialization import deserialize_value
from dbos._sys_db import WorkflowStatusString
from dbos._utils import INTERNAL_QUEUE_NAME
from tests.conftest import (
    keep_datasource_checkpoints,
    reexecute_workflow_by_id,
    retry_until_success,
    retry_until_success_async,
    set_workflow_status,
)

runs: Dict[str, int] = {}


@contextlib.contextmanager
def paused_queue(name: str) -> Iterator[Any]:
    """A single-slot queue whose only worker is held, so anything enqueued onto it
    stays ENQUEUED until the block exits.

    A rewind re-enqueues, so without this every assertion about the state a rewind
    leaves behind races the queue manager picking the workflow back up and
    overwriting it.
    """
    released = threading.Event()
    started = threading.Event()

    @DBOS.workflow(name=f"{name}_blocker")
    def blocker() -> str:
        started.set()
        released.wait()
        return "held"

    DBOS.register_queue(name, worker_concurrency=1)
    handle = DBOS.enqueue_workflow(name, blocker)
    assert started.wait(timeout=10), f"{name} blocker never started"
    try:
        yield handle
    finally:
        released.set()
        handle.get_result()


def run_count(name: str) -> int:
    runs[name] = runs.get(name, 0) + 1
    return runs[name]


def start(fn: Any, name: str) -> str:
    """Run a workflow to completion under a fresh ID and return that ID."""
    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        DBOS.start_workflow(fn, name).get_result()
    return workflow_id


def step_id_of(workflow_id: str, function_name: str, *, occurrence: int = 0) -> int:
    matches = [
        step["function_id"]
        for step in DBOS.list_workflow_steps(workflow_id)
        if step["function_name"] == function_name
        or step["function_name"].endswith("." + function_name)
    ]
    assert len(matches) > occurrence, (
        f"{workflow_id} has {len(matches)} {function_name} steps, "
        f"wanted index {occurrence}"
    )
    return matches[occurrence]


def status_row(dbos: DBOS, workflow_id: str) -> Any:
    with dbos._sys_db.engine.begin() as c:
        return c.execute(
            sa.select(SystemSchema.workflow_status).where(
                SystemSchema.workflow_status.c.workflow_uuid == workflow_id
            )
        ).one()


def output_row(dbos: DBOS, workflow_id: str) -> Any:
    with dbos._sys_db.engine.begin() as c:
        return c.execute(
            sa.select(SystemSchema.workflow_output).where(
                SystemSchema.workflow_output.c.workflow_uuid == workflow_id
            )
        ).one_or_none()


def step_ids(dbos: DBOS, workflow_id: str) -> List[int]:
    with dbos._sys_db.engine.begin() as c:
        return sorted(
            c.execute(
                sa.select(SystemSchema.operation_outputs.c.function_id).where(
                    SystemSchema.operation_outputs.c.workflow_uuid == workflow_id
                )
            ).scalars()
        )


def events_of(dbos: DBOS, workflow_id: str) -> Dict[str, Any]:
    return dbos._sys_db.get_all_events(workflow_id)


def event_history_ids(dbos: DBOS, workflow_id: str) -> List[int]:
    with dbos._sys_db.engine.begin() as c:
        return sorted(
            c.execute(
                sa.select(SystemSchema.workflow_events_history.c.function_id).where(
                    SystemSchema.workflow_events_history.c.workflow_uuid == workflow_id
                )
            ).scalars()
        )


def stream_rows(dbos: DBOS, workflow_id: str, key: str) -> List[Any]:
    """(offset, value) for a stream, including the close sentinel a reader stops at."""
    with dbos._sys_db.engine.begin() as c:
        rows = c.execute(
            sa.select(
                SystemSchema.streams.c.offset,
                SystemSchema.streams.c.value,
                SystemSchema.streams.c.serialization,
            )
            .where(
                (SystemSchema.streams.c.workflow_uuid == workflow_id)
                & (SystemSchema.streams.c.key == key)
            )
            .order_by(SystemSchema.streams.c.offset)
        ).fetchall()
    return [
        (row[0], deserialize_value(row[1], row[2], dbos._sys_db.serializer))
        for row in rows
    ]


def mailbox(dbos: DBOS, workflow_id: str) -> List[Any]:
    """(message, consumed, consumed_by_function_id) for a workflow, oldest first."""
    with dbos._sys_db.engine.begin() as c:
        rows = c.execute(
            sa.select(
                SystemSchema.notifications.c.message,
                SystemSchema.notifications.c.serialization,
                SystemSchema.notifications.c.consumed,
                SystemSchema.notifications.c.consumed_by_function_id,
            )
            .where(SystemSchema.notifications.c.destination_uuid == workflow_id)
            .order_by(SystemSchema.notifications.c.created_at_epoch_ms)
        ).fetchall()
    return [
        (
            deserialize_value(row[0], row[1], dbos._sys_db.serializer),
            row[2],
            row[3],
        )
        for row in rows
    ]


#######################################
## Notifications
#######################################


def test_rewind_deletes_notifications(dbos: DBOS) -> None:
    @DBOS.workflow()
    def receiver(name: str) -> str:
        run = run_count(name)
        first = DBOS.recv("cmd", timeout_seconds=10)
        second = DBOS.recv("cmd", timeout_seconds=10)
        return f"{first}{second}:{run}"

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        handle = DBOS.start_workflow(receiver, "partial-delete")
    DBOS.send(workflow_id, "a", "cmd")
    DBOS.send(workflow_id, "b", "cmd")
    assert handle.get_result() == "ab:1"

    # Each recv stamped the row it took with its own step, which is what lets the
    # rewind delete exactly the messages the discarded steps consumed.
    first_recv = step_id_of(workflow_id, "DBOS.recv")
    second_recv = step_id_of(workflow_id, "DBOS.recv", occurrence=1)
    assert first_recv != second_recv
    # A message that arrives once the workflow is done sits unconsumed.
    DBOS.send(workflow_id, "stray", "cmd")
    assert mailbox(dbos, workflow_id) == [
        ("a", True, first_recv),
        ("b", True, second_recv),
        ("stray", False, None),
    ]

    with paused_queue("rewind_delete_gate"):
        dbos._sys_db.rewind_workflow(
            workflow_id, second_recv, queue_name="rewind_delete_gate"
        )
        # The message the discarded step took is gone, and so is the one still
        # waiting. The first recv's message stays consumed: its step survived the cut.
        assert mailbox(dbos, workflow_id) == [("a", True, first_recv)]
        # A message that arrives after the cut is what the replayed recv gets.
        DBOS.send(workflow_id, "c", "cmd")

    assert DBOS.retrieve_workflow(workflow_id).get_result() == "ac:2"
    assert mailbox(dbos, workflow_id) == [
        ("a", True, first_recv),
        ("c", True, second_recv),
    ]


@pytest.mark.parametrize("use_client", [False, True])
def test_rewind_keeps_messages_from_the_cut(
    dbos: DBOS, client: DBOSClient, use_client: bool
) -> None:
    @DBOS.workflow()
    def receiver() -> str:
        first = DBOS.recv("cmd", timeout_seconds=10)
        second = DBOS.recv("cmd", timeout_seconds=10)
        return f"{first}:{second}"

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        handle = DBOS.start_workflow(receiver)
    DBOS.send(workflow_id, "request", "cmd")
    DBOS.send(workflow_id, "approved", "cmd")
    assert handle.get_result() == "request:approved"
    first = step_id_of(workflow_id, "DBOS.recv")
    second = step_id_of(workflow_id, "DBOS.recv", occurrence=1)
    DBOS.send(workflow_id, "next", "cmd")

    rewind = client.rewind_workflow if use_client else DBOS.rewind_workflow
    with paused_queue("keep_messages_gate"):
        replay = rewind(
            workflow_id,
            start_step=second,
            queue_name="keep_messages_gate",
            keep_messages=True,
        )
        assert mailbox(dbos, workflow_id) == [
            ("request", True, first),
            ("approved", False, None),
            ("next", False, None),
        ]
    assert replay.get_result() == "request:approved"
    assert mailbox(dbos, workflow_id) == [
        ("request", True, first),
        ("approved", True, second),
        ("next", False, None),
    ]


def start_workflow_with_legacy_read(dbos: DBOS) -> str:
    @DBOS.workflow()
    def receiver() -> Any:
        return DBOS.recv("approval", timeout_seconds=5)

    handle = DBOS.start_workflow(receiver)
    workflow_id = handle.workflow_id
    DBOS.send(workflow_id, "granted", "approval")
    assert handle.get_result() == "granted"

    # Before migration 121, a read marked the message consumed without a step ID.
    notifications = SystemSchema.notifications
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(notifications)
            .where(notifications.c.destination_uuid == workflow_id)
            .values(consumed_by_function_id=None)
        )

    return workflow_id


@pytest.mark.parametrize("keep_messages", [False, True])
def test_rewind_keeps_messages_read_before_step_tracking(
    dbos: DBOS, keep_messages: bool
) -> None:
    workflow_id = start_workflow_with_legacy_read(dbos)
    first = step_id_of(workflow_id, "DBOS.recv")
    partial = DBOS.rewind_workflow(
        workflow_id, start_step=first + 1, keep_messages=keep_messages
    )
    assert partial.get_result() == "granted"
    assert mailbox(dbos, workflow_id) == [("granted", True, None)]

    full = DBOS.rewind_workflow(workflow_id, keep_messages=True)
    assert full.get_result() == "granted"
    assert mailbox(dbos, workflow_id) == [("granted", True, first)]


def test_full_rewind_does_not_replay_discarded_legacy_messages(dbos: DBOS) -> None:
    workflow_id = start_workflow_with_legacy_read(dbos)

    reset = DBOS.rewind_workflow(workflow_id)
    DBOS.send(workflow_id, "declined", "approval")
    assert reset.get_result() == "declined"

    replay = DBOS.rewind_workflow(workflow_id, keep_messages=True)
    assert replay.get_result() == "declined"
    first = step_id_of(workflow_id, "DBOS.recv")
    assert mailbox(dbos, workflow_id) == [("declined", True, first)]


@pytest.mark.asyncio
async def test_async_rewind_keeps_messages_sent_after_failure(
    dbos: DBOS, client: DBOSClient
) -> None:
    @DBOS.workflow()
    async def receiver() -> str:
        approval = await DBOS.recv_async("approval", timeout_seconds=0)
        if approval is None:
            raise ValueError("no approval yet")
        return str(approval)

    handle = await DBOS.start_workflow_async(receiver)
    with pytest.raises(ValueError, match="no approval yet"):
        await handle.get_result()
    await DBOS.send_async(handle.workflow_id, "approved", "approval")
    replay = await client.rewind_workflow_async(handle.workflow_id, keep_messages=True)
    assert await replay.get_result() == "approved"
    replay = await DBOS.rewind_workflow_async(handle.workflow_id, keep_messages=True)
    assert await replay.get_result() == "approved"


def test_batch_rewind_keeps_messages_at_each_cut(dbos: DBOS) -> None:
    @DBOS.workflow()
    def receiver() -> str:
        first = DBOS.recv("cmd", timeout_seconds=10)
        second = DBOS.recv("cmd", timeout_seconds=10)
        return f"{first}:{second}"

    ids = []
    for name in ("one", "two", "untouched"):
        handle = DBOS.start_workflow(receiver)
        ids.append(handle.workflow_id)
        DBOS.send(handle.workflow_id, name, "cmd")
        DBOS.send(handle.workflow_id, "ok", "cmd")
        assert handle.get_result() == f"{name}:ok"

    first = step_id_of(ids[0], "DBOS.recv")
    second = step_id_of(ids[1], "DBOS.recv", occurrence=1)
    with paused_queue("batch_messages_gate"):
        dbos._rewind_workflows(
            ids[:2],
            [first, second],
            queue_name="batch_messages_gate",
            keep_messages=True,
        )
        assert mailbox(dbos, ids[0]) == [("one", False, None), ("ok", False, None)]
        assert mailbox(dbos, ids[1]) == [("two", True, first), ("ok", False, None)]
        assert mailbox(dbos, ids[2]) == [
            ("untouched", True, first),
            ("ok", True, second),
        ]
    assert DBOS.retrieve_workflow(ids[0]).get_result() == "one:ok"
    assert DBOS.retrieve_workflow(ids[1]).get_result() == "two:ok"


def test_conductor_rejects_keep_messages(
    client: DBOSClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    conductor = MagicMock()
    monkeypatch.setattr(client, "_conductor", conductor)
    with pytest.raises(DBOSException, match="keep_messages"):
        client.rewind_workflow("wf", keep_messages=True)
    with pytest.raises(DBOSException, match="keep_messages"):
        asyncio.run(client.rewind_workflow_async("wf", keep_messages=True))
    conductor.rewind_workflow.assert_not_called()
    client.rewind_workflow("wf")
    conductor.rewind_workflow.assert_called_once()


#######################################
## Events
#######################################


def test_rewind_unpublishes_events(dbos: DBOS) -> None:
    @DBOS.workflow()
    def publisher(name: str) -> str:
        run = run_count(name)
        DBOS.set_event("below", "kept")
        DBOS.set_event("both", "old")
        if run == 1:
            DBOS.set_event("both", "new")
            DBOS.set_event("above", "doomed")
            return "first"
        DBOS.set_event("both", "republished")
        return "second"

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        assert DBOS.start_workflow(publisher, "events").get_result() == "first"
    assert events_of(dbos, workflow_id) == {
        "below": "kept",
        "both": "new",
        "above": "doomed",
    }

    # Cut just after the second set_event, so "below" and the first "both" survive.
    cut = step_id_of(workflow_id, "DBOS.setEvent", occurrence=2)

    with paused_queue("rewind_events_gate"):
        dbos._sys_db.rewind_workflow(workflow_id, cut, queue_name="rewind_events_gate")
        assert events_of(dbos, workflow_id) == {
            # Never touched past the cut, so left exactly as it was.
            "below": "kept",
            # Reverted to its last value from below the cut, not deleted.
            "both": "old",
            # "above" was only ever published past the cut, so it is gone entirely.
        }
        assert event_history_ids(dbos, workflow_id) == [1, 2]

        # And that is what a peer reading by key sees, not the discarded values.
        assert DBOS.get_event(workflow_id, "both", 1) == "old"
        assert DBOS.get_event(workflow_id, "above", 1) is None

    assert DBOS.retrieve_workflow(workflow_id).get_result() == "second"

    # The replay republishes over the reverted state with a new value, which is
    # again what peers read. "above" stays gone: nothing sets it again.
    assert events_of(dbos, workflow_id) == {"below": "kept", "both": "republished"}
    assert DBOS.get_event(workflow_id, "both", 2) == "republished"
    assert DBOS.get_event(workflow_id, "below", 2) == "kept"
    assert DBOS.get_event(workflow_id, "above", 1) is None


#######################################
## Streams
#######################################


def test_rewind_keeps_stream_entries(dbos: DBOS) -> None:
    @DBOS.workflow()
    def writer(name: str) -> str:
        run = run_count(name)
        DBOS.write_stream("log", f"a{run}")
        DBOS.write_stream("log", f"b{run}")
        return f"run{run}"

    workflow_id = start(writer, "stream-keep")
    assert list(DBOS.read_stream(workflow_id, "log")) == ["a1", "b1"]

    dbos._sys_db.rewind_workflow(workflow_id, 1)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == "run2"

    # Offsets are addresses peers read by, so the discarded run's entries keep
    # theirs and the replay appends. Deleting would hand offset 0 a new value.
    assert list(DBOS.read_stream(workflow_id, "log")) == ["a1", "b1", "a2", "b2"]
    assert [row[0] for row in stream_rows(dbos, workflow_id, "log")] == [0, 1, 2, 3]


def test_rewind_reopens_a_closed_stream(dbos: DBOS) -> None:
    @DBOS.workflow()
    def writer(name: str) -> str:
        DBOS.write_stream("out", f"v{run_count(name)}")
        DBOS.close_stream("out")
        return f"run{runs[name]}"

    workflow_id = start(writer, "stream-close")
    assert list(DBOS.read_stream(workflow_id, "out")) == ["v1"]

    # The sentinel terminates every reader that reaches it, so one left over from
    # the discarded run would hide the replay's entry with no error anywhere.
    dbos._sys_db.rewind_workflow(workflow_id, 1)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == "run2"
    assert list(DBOS.read_stream(workflow_id, "out")) == ["v1", "v2"]

    # Cut above the close, the sentinel is not the discarded run's to undo: its
    # step survives, so nothing replays it and it has to stay.
    dbos._sys_db.rewind_workflow(workflow_id, 3)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == "run3"
    rows = stream_rows(dbos, workflow_id, "out")
    assert [row[1] for row in rows] == ["v1", "v2", "__DBOS_STREAM_CLOSED__"]


def test_rewind_reopens_a_stream_a_reader_is_partway_through(dbos: DBOS) -> None:
    @DBOS.workflow()
    def writer(name: str) -> str:
        DBOS.write_stream("out", f"v{run_count(name)}")
        DBOS.close_stream("out")
        return f"run{runs[name]}"

    workflow_id = start(writer, "stream-close-reader")
    reader = DBOS.read_stream(workflow_id, "out")
    assert next(reader) == "v1"

    # The reader fetched the close sentinel with "v1" in one batch. The rewind deletes
    # that sentinel, so the reader must not stop on its earlier copy.
    dbos._sys_db.rewind_workflow(workflow_id, 1)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == "run2"
    assert list(reader) == ["v2"]


#######################################
## Child workflows
#######################################


def test_rewound_parent_adopts_its_existing_child(dbos: DBOS) -> None:
    child_runs: List[str] = []

    @DBOS.workflow()
    def child(value: int) -> int:
        child_runs.append("ran")
        return value * 2

    @DBOS.workflow()
    def parent(name: str) -> int:
        run = run_count(name)
        handle = DBOS.start_workflow(child, 21)
        return handle.get_result() + run

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        assert DBOS.start_workflow(parent, "adopt").get_result() == 43
    assert len(child_runs) == 1
    child_id = f"{workflow_id}-1"
    assert DBOS.retrieve_workflow(child_id).get_result() == 42

    dbos._sys_db.rewind_workflow(workflow_id, 1)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == 44

    assert len(child_runs) == 1
    assert DBOS.retrieve_workflow(child_id).get_result() == 42


def test_rewind_child_then_parent_to_repair_a_failure(dbos: DBOS) -> None:
    child_runs: List[str] = []

    @DBOS.workflow()
    def child(value: int) -> int:
        child_runs.append("ran")
        if len(child_runs) == 1:
            raise ValueError("child is bogus")
        return value * 2

    @DBOS.workflow()
    def parent(name: str) -> int:
        run_count(name)
        handle = DBOS.start_workflow(child, 21)
        return handle.get_result()

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        handle = DBOS.start_workflow(parent, "repair")
    with pytest.raises(ValueError, match="child is bogus"):
        handle.get_result()

    child_id = f"{workflow_id}-1"
    assert DBOS.retrieve_workflow(child_id).get_status().status == "ERROR"
    assert DBOS.retrieve_workflow(workflow_id).get_status().status == "ERROR"

    # Repair the child on its own first.
    dbos._sys_db.rewind_workflow(child_id, 1)
    assert DBOS.retrieve_workflow(child_id).get_result() == 42

    # Then rewind the parent to the getResult that failed. The earlier step that
    # started the child survives, and the replay picks up the repaired result.
    get_result_step = step_id_of(workflow_id, "DBOS.getResult")
    dbos._sys_db.rewind_workflow(workflow_id, get_result_step)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == 42
    assert len(child_runs) == 2


#######################################
## Queues, partitions, versions
#######################################


def test_rewind_onto_a_queue_with_a_partition_key(dbos: DBOS) -> None:
    @DBOS.workflow()
    def counter(name: str) -> int:
        return run_count(name)

    DBOS.register_queue("rewind_partitioned", partition_concurrency=1)

    workflow_id = str(uuid.uuid4())
    with SetEnqueueOptions(queue_partition_key="original"):
        with SetWorkflowID(workflow_id):
            handle = DBOS.enqueue_workflow("rewind_partitioned", counter, "partition")
    assert handle.get_result() == 1

    dbos._sys_db.rewind_workflow(
        workflow_id,
        1,
        queue_name="rewind_partitioned",
        queue_partition_key="repaired",
    )
    assert DBOS.retrieve_workflow(workflow_id).get_result() == 2
    status = DBOS.retrieve_workflow(workflow_id).get_status()
    assert status.queue_name == "rewind_partitioned"
    assert status.queue_partition_key == "repaired"

    # Omitting the queue keeps the queue and partition key
    dbos._sys_db.rewind_workflow(workflow_id, 1)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == 3
    status = DBOS.retrieve_workflow(workflow_id).get_status()
    assert status.queue_name == "rewind_partitioned"
    assert status.queue_partition_key == "repaired"

    # A key alone moves the workflow to that partition of the same queue
    dbos._sys_db.rewind_workflow(workflow_id, 1, queue_partition_key="moved")
    assert DBOS.retrieve_workflow(workflow_id).get_result() == 4
    status = DBOS.retrieve_workflow(workflow_id).get_status()
    assert status.queue_name == "rewind_partitioned"
    assert status.queue_partition_key == "moved"

    # Naming a queue without a key changes only the queue
    dbos._sys_db.rewind_workflow(workflow_id, 1, queue_name=INTERNAL_QUEUE_NAME)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == 5
    status = DBOS.retrieve_workflow(workflow_id).get_status()
    assert status.queue_name == INTERNAL_QUEUE_NAME
    assert status.queue_partition_key == "moved"


def test_rewind_onto_a_different_application_version(dbos: DBOS) -> None:
    @DBOS.workflow()
    def counter(name: str) -> int:
        return run_count(name)

    workflow_id = start(counter, "version")
    running_version = status_row(dbos, workflow_id).application_version

    # Dequeueing matches on application version, so a workflow restamped with a
    # version nothing is running on stays enqueued instead of replaying.
    dbos._sys_db.rewind_workflow(
        workflow_id, 1, application_version="not-this-deployment"
    )
    assert status_row(dbos, workflow_id).application_version == "not-this-deployment"
    time.sleep(2.5)  # several queue polls, any of which would pick it up
    assert status_row(dbos, workflow_id).status == WorkflowStatusString.ENQUEUED.value
    assert runs["version"] == 1

    # Getting out of that takes a cancel first: the workflow is ENQUEUED now, and
    # only a terminal workflow can be rewound.
    with pytest.raises(DBOSException, match="only a workflow in a terminal state"):
        dbos._sys_db.rewind_workflow(
            workflow_id, 1, application_version=running_version
        )
    DBOS.cancel_workflow(workflow_id)

    # Restamped with the version this executor is running, it replays
    dbos._sys_db.rewind_workflow(workflow_id, 1, application_version=running_version)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == 2

    # Omitted, the workflow keeps the version it already had
    dbos._sys_db.rewind_workflow(workflow_id, 1)
    assert DBOS.retrieve_workflow(workflow_id).get_result() == 3
    assert status_row(dbos, workflow_id).application_version == running_version


#######################################
## Database state between rewind and replay
#######################################


def test_database_state_between_rewind_and_replay(dbos: DBOS) -> None:
    """Everything a rewind writes, observed before the queue manager picks the
    workflow back up."""

    @DBOS.workflow()
    def subject(name: str) -> str:
        run = run_count(name)
        DBOS.set_event("phase", f"run{run}")
        DBOS.recv("cmd", timeout_seconds=10)
        return f"run{run}"

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        handle = DBOS.start_workflow(subject, "dbstate")
    DBOS.send(workflow_id, "go", "cmd")
    assert handle.get_result() == "run1"

    before = status_row(dbos, workflow_id)
    assert before.status == WorkflowStatusString.SUCCESS.value
    assert before.completed_at is not None

    with paused_queue("rewind_gate"):
        dbos._sys_db.rewind_workflow(
            workflow_id, 1, queue_name="rewind_gate", queue_partition_key="pk"
        )

        after = status_row(dbos, workflow_id)
        assert after.status == WorkflowStatusString.ENQUEUED.value
        assert after.queue_name == "rewind_gate"
        assert after.queue_partition_key == "pk"
        assert after.recovery_attempts == 0
        assert after.started_at_epoch_ms is None
        assert after.completed_at is None
        assert after.workflow_deadline_epoch_ms is None
        assert after.deduplication_id is None
        # The identity of the workflow is untouched: same name, inputs, created_at.
        assert after.name == before.name
        assert after.created_at == before.created_at

        assert step_ids(dbos, workflow_id) == []
        assert event_history_ids(dbos, workflow_id) == []
        assert events_of(dbos, workflow_id) == {}
        assert mailbox(dbos, workflow_id) == []
        assert output_row(dbos, workflow_id) is None
        assert after.output is None
        assert after.error is None
        DBOS.send(workflow_id, "go", "cmd")

    assert DBOS.retrieve_workflow(workflow_id).get_result() == "run2"
    assert events_of(dbos, workflow_id) == {"phase": "run2"}


#######################################
## Refusals and validation
#######################################


def test_rewind_refuses_a_missing_workflow(dbos: DBOS) -> None:
    with pytest.raises(DBOSNonExistentWorkflowError):
        dbos._sys_db.rewind_workflow(str(uuid.uuid4()), 1)


def test_rewind_input_validation(dbos: DBOS) -> None:
    @DBOS.workflow()
    def counter(name: str) -> int:
        return run_count(name)

    workflow_id = start(counter, "validation")

    with pytest.raises(ValueError, match="must be >= 1"):
        dbos._sys_db.rewind_workflow(workflow_id, 0)

    # That wrote nothing.
    assert DBOS.retrieve_workflow(workflow_id).get_status().status == "SUCCESS"
    assert runs["validation"] == 1


#######################################
## Public API
#######################################


def test_public_rewind_api(dbos: DBOS, client: DBOSClient) -> None:
    @DBOS.workflow()
    def counter(name: str) -> int:
        return run_count(name)

    # start_step defaults to the beginning.
    workflow_id = start(counter, "single")
    assert DBOS.rewind_workflow(workflow_id).get_result() == 2
    assert DBOS.rewind_workflow(workflow_id, start_step=1).get_result() == 3

    workflow_id = start(counter, "clientsingle")
    assert client.rewind_workflow(workflow_id).get_result() == 2
    assert client.rewind_workflow(workflow_id, start_step=1).get_result() == 3


@pytest.mark.asyncio
async def test_public_rewind_api_async(dbos: DBOS, client: DBOSClient) -> None:
    @DBOS.workflow()
    def counter(name: str) -> int:
        return run_count(name)

    workflow_id = start(counter, "asyncsingle")
    handle = await DBOS.rewind_workflow_async(workflow_id, start_step=1)
    assert await handle.get_result() == 2

    workflow_id = start(counter, "asyncclientsingle")
    client_handle = await client.rewind_workflow_async(workflow_id)
    assert await client_handle.get_result() == 2


def test_rewind_from_inside_a_workflow_is_checkpointed(dbos: DBOS) -> None:
    """Rewind is an ordinary step, so a recovered caller replays it off its
    checkpoint instead of rewinding its target a second time.

    This matters because rewind is not idempotent in effect: a second one would
    either run the target again, or be refused because the first rewind left the
    target ENQUEUED rather than terminal.
    """

    @DBOS.workflow()
    def target(name: str) -> int:
        return run_count(name)

    @DBOS.workflow()
    def repairer(workflow_id: str) -> int:
        run_count("repairer")
        result: int = DBOS.rewind_workflow(workflow_id).get_result()
        return result

    target_id = start(target, "repaired")
    assert runs["repaired"] == 1

    repairer_id = str(uuid.uuid4())
    with SetWorkflowID(repairer_id):
        assert DBOS.start_workflow(repairer, target_id).get_result() == 2
    assert runs["repaired"] == 2

    rewind_step = step_id_of(repairer_id, "DBOS.rewindWorkflow")

    # Crash and recover the repairer with its checkpoints intact, which is what
    # a real executor failure looks like.
    set_workflow_status(dbos._sys_db, repairer_id, "PENDING")
    handles = DBOS._recover_pending_workflows()
    assert [h.workflow_id for h in handles] == [repairer_id]
    assert handles[0].get_result() == 2

    # The repairer body ran again, but the rewind did not: the target still has
    # only the two runs from before recovery.
    assert runs["repairer"] == 2
    assert runs["repaired"] == 2


#######################################
## Datasources
#######################################


def datasource_checkpoints(ds: SQLAlchemyDatasource, workflow_id: str) -> List[int]:
    with ds.engine.begin() as c:
        return sorted(
            c.execute(
                sa.select(ds._outputs_table.c.step_id).where(
                    ds._outputs_table.c.workflow_id == _checkpoint_id(workflow_id)
                )
            ).scalars()
        )


async def datasource_checkpoints_async(
    ds: AsyncSQLAlchemyDatasource, workflow_id: str
) -> List[int]:
    async with ds.engine.begin() as c:
        result = await c.execute(
            sa.select(ds._outputs_table.c.step_id).where(
                ds._outputs_table.c.workflow_id == _checkpoint_id(workflow_id)
            )
        )
        return sorted(result.scalars())


def table_rows(engine: sa.Engine) -> List[str]:
    with engine.begin() as c:
        return sorted(c.execute(sa.text("SELECT v FROM rows")).scalars())


async def table_rows_async(engine: Any) -> List[str]:
    async with engine.begin() as c:
        return sorted((await c.execute(sa.text("SELECT v FROM rows"))).scalars())


@contextlib.contextmanager
def launched_with_datasources(
    config: DBOSConfig, tmp_path: Any, count: int, *, keep_checkpoints: bool = False
) -> Iterator[Any]:
    """DBOS launched with `count` sqlite datasources, each holding a `rows` table."""
    DBOS.destroy(destroy_registry=True)
    dbos = DBOS(config=config)
    datasources = []
    for i in range(count):
        ds = SQLAlchemyDatasource.create(f"sqlite:///{tmp_path}/ds{i}.sqlite")
        with ds.engine.begin() as c:
            c.execute(sa.text("CREATE TABLE rows (v TEXT)"))
        datasources.append(ds)
    try:
        DBOS.launch()
        with (
            keep_datasource_checkpoints()
            if keep_checkpoints
            else contextlib.nullcontext()
        ):
            yield dbos, datasources
    finally:
        DBOS.destroy(destroy_registry=True)
        for ds in datasources:
            ds.engine.dispose()


@contextlib.asynccontextmanager
async def launched_with_async_datasources(
    config: DBOSConfig, tmp_path: Any, count: int, *, keep_checkpoints: bool = False
) -> AsyncIterator[Any]:
    DBOS.destroy(destroy_registry=True)
    dbos = DBOS(config=config)
    datasources = []
    for i in range(count):
        ds = await AsyncSQLAlchemyDatasource.create(
            f"sqlite+aiosqlite:///{tmp_path}/async_ds{i}.sqlite"
        )
        async with ds.engine.begin() as c:
            await c.execute(sa.text("CREATE TABLE rows (v TEXT)"))
        datasources.append(ds)
    try:
        DBOS.launch()
        with (
            keep_datasource_checkpoints()
            if keep_checkpoints
            else contextlib.nullcontext()
        ):
            yield dbos, datasources
    finally:
        DBOS.destroy(destroy_registry=True)
        for ds in datasources:
            await ds.engine.dispose()


def inserter(ds: SQLAlchemyDatasource) -> Any:
    def insert_row(v: str) -> str:
        ds.sql_session().execute(sa.text("INSERT INTO rows (v) VALUES (:v)"), {"v": v})
        return v

    return insert_row


def test_rewind_drops_datasource_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """Checkpoints left behind (kept here, as a cancel or failed cleanup keeps them)
    are cleared past the cut on every registered datasource. One left past the cut
    would otherwise be replayed as the transaction's result without running it."""
    with launched_with_datasources(config, tmp_path, 2, keep_checkpoints=True) as (
        dbos,
        (first, second),
    ):
        insert_first, insert_second = inserter(first), inserter(second)

        @DBOS.workflow()
        def writer(name: str) -> int:
            run = run_count(name)
            first.run_tx_step(None, insert_first, "a")
            second.run_tx_step(None, insert_second, "b")
            first.run_tx_step(None, insert_first, "c")
            second.run_tx_step(None, insert_second, "d")
            return run

        workflow_id = start(writer, "datasource")
        assert datasource_checkpoints(first, workflow_id) == [1, 3]
        assert datasource_checkpoints(second, workflow_id) == [2, 4]

        # A start_step the system database would reject must not get as far as the
        # checkpoints, which are deleted before it is ever consulted.
        with pytest.raises(ValueError, match="must be >= 1"):
            DBOS.rewind_workflow(workflow_id, start_step=0)
        assert datasource_checkpoints(first, workflow_id) == [1, 3]
        assert datasource_checkpoints(second, workflow_id) == [2, 4]
        assert runs["datasource"] == 1

        # Cut at the third step: each datasource keeps one checkpoint, loses one.
        with paused_queue("rewind_datasource_gate"):
            DBOS.rewind_workflow(
                workflow_id, start_step=3, queue_name="rewind_datasource_gate"
            )
            assert datasource_checkpoints(first, workflow_id) == [1]
            assert datasource_checkpoints(second, workflow_id) == [2]

        assert DBOS.retrieve_workflow(workflow_id).get_result() == 2
        assert datasource_checkpoints(first, workflow_id) == [1, 3]
        assert datasource_checkpoints(second, workflow_id) == [2, 4]
        # The first transaction on each datasource replayed, the second ran again.
        assert table_rows(first.engine) == ["a", "c", "c"]
        assert table_rows(second.engine) == ["b", "d", "d"]


def track_sys_db_transactions(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> Callable[[], bool]:
    """Whether the calling thread has a system database transaction open."""
    engine = dbos._sys_db.engine
    real_begin = engine.begin
    depth = threading.local()

    @contextlib.contextmanager
    def begin(*args: Any, **kwargs: Any) -> Iterator[sa.Connection]:
        depth.n = getattr(depth, "n", 0) + 1
        try:
            with real_begin(*args, **kwargs) as c:
                yield c
        finally:
            depth.n -= 1

    monkeypatch.setattr(engine, "begin", begin)
    return lambda: getattr(depth, "n", 0) > 0


def test_rewind_from_a_workflow_drops_datasource_checkpoints_once(
    config: DBOSConfig,
    cleanup_test_databases: None,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """From a workflow, the checkpoints are dropped before the step's transaction, and
    a replay of the recorded rewind neither drops them again nor checks the target,
    which the rewind left ENQUEUED."""
    with launched_with_datasources(config, tmp_path, 1, keep_checkpoints=True) as (
        dbos,
        (first,),
    ):
        insert_first = inserter(first)
        in_sys_db_txn = track_sys_db_transactions(dbos, monkeypatch)
        drops_in_txn: List[bool] = []
        real_drop = workflow_commands._delete_datasource_checkpoints

        def drop(*args: Any, **kwargs: Any) -> None:
            drops_in_txn.append(in_sys_db_txn())
            real_drop(*args, **kwargs)

        monkeypatch.setattr(workflow_commands, "_delete_datasource_checkpoints", drop)

        @DBOS.workflow()
        def writer(name: str) -> int:
            first.run_tx_step(None, insert_first, "a")
            first.run_tx_step(None, insert_first, "b")
            return run_count(name)

        @DBOS.workflow()
        def repairer(workflow_id: str) -> str:
            DBOS.rewind_workflow(
                workflow_id, start_step=2, queue_name="rewind_from_workflow_gate"
            )
            return "rewound"

        workflow_id = start(writer, "from_workflow")
        assert datasource_checkpoints(first, workflow_id) == [1, 2]

        repairer_id = str(uuid.uuid4())
        with paused_queue("rewind_from_workflow_gate"):
            with SetWorkflowID(repairer_id):
                assert DBOS.start_workflow(repairer, workflow_id).get_result() == (
                    "rewound"
                )
            assert datasource_checkpoints(first, workflow_id) == [1]
            assert drops_in_txn == [False]
            assert DBOS.get_workflow_status(workflow_id).status == "ENQUEUED"  # type: ignore[union-attr]

            # Replay only the repairer: recovery would also re-enqueue the gate's
            # blocker, freeing the slot the target is waiting for.
            assert reexecute_workflow_by_id(dbos, repairer_id).get_result() == (
                "rewound"
            )
            assert DBOS.get_workflow_status(workflow_id).status == "ENQUEUED"  # type: ignore[union-attr]
            assert [
                s["function_name"] for s in DBOS.list_workflow_steps(repairer_id)
            ] == ["DBOS.rewindWorkflow"]
            assert drops_in_txn == [False]

        assert DBOS.retrieve_workflow(workflow_id).get_result() == 2
        assert table_rows(first.engine) == ["a", "b", "b"]


def test_rewind_after_completion_reruns_transactions_past_the_cut(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """Completion cleared the checkpoints, so steps before the cut replay from their
    step checkpoints and the transactions past it run again."""
    with launched_with_datasources(config, tmp_path, 2) as (dbos, (first, second)):
        insert_first, insert_second = inserter(first), inserter(second)

        @DBOS.workflow()
        def writer(name: str) -> int:
            run = run_count(name)
            first.run_tx_step(None, insert_first, "a")
            second.run_tx_step(None, insert_second, "b")
            first.run_tx_step(None, insert_first, "c")
            second.run_tx_step(None, insert_second, "d")
            return run

        workflow_id = start(writer, "rewind-after-cleanup")
        assert datasource_checkpoints(first, workflow_id) == []
        assert datasource_checkpoints(second, workflow_id) == []
        assert DBOS.rewind_workflow(workflow_id, start_step=3).get_result() == 2
        assert datasource_checkpoints(first, workflow_id) == []
        assert datasource_checkpoints(second, workflow_id) == []
        assert table_rows(first.engine) == ["a", "c", "c"]
        assert table_rows(second.engine) == ["b", "d", "d"]


@pytest.mark.asyncio
async def test_rewind_drops_async_datasource_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    async with launched_with_async_datasources(
        config, tmp_path, 2, keep_checkpoints=True
    ) as (
        dbos,
        (first, second),
    ):

        async def insert_first(v: str) -> str:
            await first.sql_session().execute(
                sa.text("INSERT INTO rows (v) VALUES (:v)"), {"v": v}
            )
            return v

        async def insert_second(v: str) -> str:
            await second.sql_session().execute(
                sa.text("INSERT INTO rows (v) VALUES (:v)"), {"v": v}
            )
            return v

        @DBOS.workflow()
        async def writer(name: str) -> int:
            run = run_count(name)
            await first.run_tx_step_async(None, insert_first, "a")
            await second.run_tx_step_async(None, insert_second, "b")
            await first.run_tx_step_async(None, insert_first, "c")
            await second.run_tx_step_async(None, insert_second, "d")
            return run

        workflow_id = str(uuid.uuid4())
        with SetWorkflowID(workflow_id):
            assert await writer("async-datasource") == 1
        assert await datasource_checkpoints_async(first, workflow_id) == [1, 3]
        assert await datasource_checkpoints_async(second, workflow_id) == [2, 4]

        handle = await DBOS.rewind_workflow_async(workflow_id)
        assert await handle.get_result() == 2
        assert await datasource_checkpoints_async(first, workflow_id) == [1, 3]
        assert await datasource_checkpoints_async(second, workflow_id) == [2, 4]
        # Everything ran again.
        assert await table_rows_async(first.engine) == ["a", "a", "c", "c"]
        assert await table_rows_async(second.engine) == ["b", "b", "d", "d"]


def test_a_failed_rewind_leaves_the_workflow_untouched_and_can_be_retried(
    config: DBOSConfig,
    cleanup_test_databases: None,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The datasources' checkpoints are deleted first and the system database is
    rewound last, so whichever part fails the workflow keeps its terminal status
    and nothing stale is ever replayed: a checkpoint delete is idempotent, so
    rewinding again finishes the job."""
    with launched_with_datasources(config, tmp_path, 2, keep_checkpoints=True) as (
        dbos,
        (first, second),
    ):
        insert_first, insert_second = inserter(first), inserter(second)

        @DBOS.workflow()
        def writer(name: str) -> int:
            run = run_count(name)
            first.run_tx_step(None, insert_first, "a")
            second.run_tx_step(None, insert_second, "b")
            first.run_tx_step(None, insert_first, "c")
            second.run_tx_step(None, insert_second, "d")
            return run

        workflow_id = start(writer, "delete-failure")
        assert datasource_checkpoints(first, workflow_id) == [1, 3]
        assert datasource_checkpoints(second, workflow_id) == [2, 4]

        # One datasource's delete fails: the system database is not rewound, so
        # the workflow stays SUCCESS and is not re-enqueued. The datasource
        # deleted before it is already cleared, which a retry tolerates.
        def failing_delete(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("datasource down")

        monkeypatch.setattr(second, "_delete_checkpoints", failing_delete)
        with pytest.raises(RuntimeError, match="datasource down"):
            DBOS.rewind_workflow(workflow_id)
        status = DBOS.retrieve_workflow(workflow_id).get_status()
        assert status.status == "SUCCESS"
        assert datasource_checkpoints(first, workflow_id) == []
        assert datasource_checkpoints(second, workflow_id) == [2, 4]
        assert runs["delete-failure"] == 1

        # The system database rewind fails: every checkpoint is already gone but
        # the workflow stays SUCCESS, so nothing runs against the missing history.
        monkeypatch.undo()

        def failing_rewind(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("system database unavailable")

        monkeypatch.setattr(dbos._sys_db, "rewind_workflow", failing_rewind)
        with pytest.raises(RuntimeError, match="system database unavailable"):
            DBOS.rewind_workflow(workflow_id)
        assert DBOS.retrieve_workflow(workflow_id).get_status().status == "SUCCESS"
        assert datasource_checkpoints(first, workflow_id) == []
        assert datasource_checkpoints(second, workflow_id) == []
        assert runs["delete-failure"] == 1

        # Retrying replays from scratch and repeats every transaction.
        monkeypatch.undo()
        assert DBOS.rewind_workflow(workflow_id).get_result() == 2
        assert datasource_checkpoints(first, workflow_id) == [1, 3]
        assert datasource_checkpoints(second, workflow_id) == [2, 4]
        assert table_rows(first.engine) == ["a", "a", "c", "c"]
        assert table_rows(second.engine) == ["b", "b", "d", "d"]


def test_rewind_with_datasources_refuses_an_active_workflow(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """The checkpoints are deleted before the system database is rewound, so the
    terminal-state check has to run first or a running workflow would lose them."""
    with launched_with_datasources(config, tmp_path, 1) as (dbos, (ds,)):
        insert = inserter(ds)
        checkpointed, release = threading.Event(), threading.Event()

        @DBOS.workflow()
        def blocker() -> None:
            ds.run_tx_step(None, insert, "a")
            checkpointed.set()
            release.wait(10)

        handle = DBOS.start_workflow(blocker)
        assert checkpointed.wait(10)
        assert datasource_checkpoints(ds, handle.workflow_id) == [1]
        with pytest.raises(DBOSException, match="only a workflow in a terminal state"):
            DBOS.rewind_workflow(handle.workflow_id)
        assert datasource_checkpoints(ds, handle.workflow_id) == [1]
        release.set()
        handle.get_result()
        with pytest.raises(DBOSNonExistentWorkflowError):
            DBOS.rewind_workflow("no-such-workflow")


def test_client_rewind_reruns_datasource_transactions(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    with launched_with_datasources(config, tmp_path, 2) as (dbos, (first, second)):
        insert_first, insert_second = inserter(first), inserter(second)

        @DBOS.workflow()
        def writer(name: str) -> int:
            run = run_count(name)
            first.run_tx_step(None, insert_first, "a")
            second.run_tx_step(None, insert_second, "b")
            first.run_tx_step(None, insert_first, "c")
            second.run_tx_step(None, insert_second, "d")
            return run

        workflow_id = start(writer, "client-datasource")
        assert config["system_database_url"] is not None
        client = DBOSClient(system_database_url=config["system_database_url"])
        try:
            # The client only rewinds the system database, but completion already
            # cleared the checkpoints: steps before the cut replay from their step
            # checkpoints and the transactions past it run again.
            # Checkpoints a cancel leaves are still replayed (documented client limitation).
            assert datasource_checkpoints(first, workflow_id) == []
            assert client.rewind_workflow(workflow_id, start_step=3).get_result() == 2
            assert datasource_checkpoints(first, workflow_id) == []
            assert datasource_checkpoints(second, workflow_id) == []
            assert table_rows(first.engine) == ["a", "c", "c"]
            assert table_rows(second.engine) == ["b", "d", "d"]
        finally:
            client.destroy()


@pytest.mark.asyncio
async def test_async_client_rewind_reruns_datasource_transactions(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    async with launched_with_async_datasources(config, tmp_path, 2) as (
        dbos,
        (first, second),
    ):

        async def insert_first(v: str) -> str:
            await first.sql_session().execute(
                sa.text("INSERT INTO rows (v) VALUES (:v)"), {"v": v}
            )
            return v

        async def insert_second(v: str) -> str:
            await second.sql_session().execute(
                sa.text("INSERT INTO rows (v) VALUES (:v)"), {"v": v}
            )
            return v

        @DBOS.workflow()
        async def writer(name: str) -> int:
            run = run_count(name)
            await first.run_tx_step_async(None, insert_first, "a")
            await second.run_tx_step_async(None, insert_second, "b")
            await first.run_tx_step_async(None, insert_first, "c")
            await second.run_tx_step_async(None, insert_second, "d")
            return run

        workflow_id = str(uuid.uuid4())
        with SetWorkflowID(workflow_id):
            assert await writer("async-client-datasource") == 1
        assert config["system_database_url"] is not None
        client = DBOSClient(system_database_url=config["system_database_url"])
        try:
            handle = await client.rewind_workflow_async(workflow_id, start_step=3)
            assert await handle.get_result() == 2
            assert await datasource_checkpoints_async(first, workflow_id) == []
            assert await datasource_checkpoints_async(second, workflow_id) == []
            assert await table_rows_async(first.engine) == ["a", "c", "c"]
            assert await table_rows_async(second.engine) == ["b", "d", "d"]
        finally:
            client.destroy()


#######################################
## Datasource checkpoints at completion
#######################################


def test_completion_drops_datasource_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """Checkpoints hold while the workflow runs and are cleared from every datasource
    once it succeeds, since its step checkpoints then cover each transaction."""
    with launched_with_datasources(config, tmp_path, 2) as (dbos, (first, second)):
        insert_first, insert_second = inserter(first), inserter(second)
        checkpointed, release = threading.Event(), threading.Event()

        @DBOS.workflow()
        def writer() -> str:
            first.run_tx_step(None, insert_first, "a")
            second.run_tx_step(None, insert_second, "b")
            checkpointed.set()
            release.wait(10)
            return "done"

        handle = DBOS.start_workflow(writer)
        assert checkpointed.wait(10)
        assert datasource_checkpoints(first, handle.workflow_id) == [1]
        assert datasource_checkpoints(second, handle.workflow_id) == [2]
        release.set()
        assert handle.get_result() == "done"
        assert datasource_checkpoints(first, handle.workflow_id) == []
        assert datasource_checkpoints(second, handle.workflow_id) == []
        assert table_rows(first.engine) == ["a"]
        assert table_rows(second.engine) == ["b"]


@pytest.mark.asyncio
async def test_completion_drops_async_datasource_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    async with launched_with_async_datasources(config, tmp_path, 1) as (dbos, (ds,)):

        async def insert(v: str) -> str:
            await ds.sql_session().execute(
                sa.text("INSERT INTO rows (v) VALUES (:v)"), {"v": v}
            )
            return v

        checkpointed, release = asyncio.Event(), asyncio.Event()

        @DBOS.workflow()
        async def writer() -> str:
            await ds.run_tx_step_async(None, insert, "a")
            checkpointed.set()
            await asyncio.wait_for(release.wait(), 10)
            return "done"

        handle = await DBOS.start_workflow_async(writer)
        await asyncio.wait_for(checkpointed.wait(), 10)
        assert await datasource_checkpoints_async(ds, handle.workflow_id) == [1]
        release.set()
        assert await handle.get_result() == "done"
        assert await datasource_checkpoints_async(ds, handle.workflow_id) == []
        assert await table_rows_async(ds.engine) == ["a"]


def test_error_drops_datasource_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    with launched_with_datasources(config, tmp_path, 1) as (dbos, (ds,)):
        insert = inserter(ds)

        @DBOS.workflow()
        def failer() -> None:
            ds.run_tx_step(None, insert, "a")
            raise ValueError("workflow failed")

        workflow_id = str(uuid.uuid4())
        with SetWorkflowID(workflow_id), pytest.raises(ValueError):
            failer()
        assert DBOS.retrieve_workflow(workflow_id).get_status().status == "ERROR"
        assert datasource_checkpoints(ds, workflow_id) == []


def test_a_database_error_drops_datasource_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """A workflow failed by its own SQL error is cleared like any other failure."""
    with launched_with_datasources(config, tmp_path, 1) as (dbos, (ds,)):
        insert = inserter(ds)

        def bad_sql() -> None:
            ds.sql_session().execute(sa.text("SELECT * FROM no_such_table"))

        @DBOS.workflow()
        def failer() -> None:
            ds.run_tx_step(None, insert, "a")
            ds.run_tx_step(None, bad_sql)

        workflow_id = str(uuid.uuid4())
        with SetWorkflowID(workflow_id), pytest.raises(OperationalError):
            failer()
        assert DBOS.retrieve_workflow(workflow_id).get_status().status == "ERROR"
        assert datasource_checkpoints(ds, workflow_id) == []


def test_cancelled_workflow_keeps_datasource_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """A cancelled workflow can be resumed, and a transaction whose step checkpoint
    was lost is then replayed off its datasource checkpoint rather than run again."""
    with launched_with_datasources(config, tmp_path, 1) as (dbos, (ds,)):
        insert = inserter(ds)
        checkpointed, release = threading.Event(), threading.Event()

        @DBOS.step()
        def after() -> None:
            pass

        @DBOS.workflow()
        def writer() -> str:
            ds.run_tx_step(None, insert, "a")
            checkpointed.set()
            release.wait(10)
            after()
            return "done"

        handle = DBOS.start_workflow(writer)
        workflow_id = handle.workflow_id
        assert checkpointed.wait(10)
        DBOS.cancel_workflow(workflow_id)
        release.set()
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            handle.get_result()

        def execution_left() -> None:
            assert workflow_id not in dbos._active_workflows_set.activeList()

        retry_until_success(execution_left, interval=0.1, max_attempts=100)
        assert datasource_checkpoints(ds, workflow_id) == [1]

        # Lose the transaction's step checkpoint, as a crash just after its commit would.
        with dbos._sys_db.engine.begin() as c:
            c.execute(
                sa.delete(SystemSchema.operation_outputs).where(
                    SystemSchema.operation_outputs.c.workflow_uuid == workflow_id
                )
            )
        assert DBOS.resume_workflow(workflow_id).get_result() == "done"
        assert table_rows(ds.engine) == ["a"]
        assert datasource_checkpoints(ds, workflow_id) == []


def test_a_failed_cleanup_still_records_the_outcome(
    config: DBOSConfig,
    cleanup_test_databases: None,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A leftover checkpoint is harmless, so a datasource that cannot be cleared
    neither fails the workflow nor stops the others from being cleared."""
    with launched_with_datasources(config, tmp_path, 2) as (dbos, (first, second)):
        insert_first, insert_second = inserter(first), inserter(second)

        @DBOS.workflow()
        def writer() -> str:
            first.run_tx_step(None, insert_first, "a")
            second.run_tx_step(None, insert_second, "b")
            return "done"

        def failing_delete(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("datasource down")

        monkeypatch.setattr(first, "_delete_checkpoints_if_owner", failing_delete)
        workflow_id = str(uuid.uuid4())
        with SetWorkflowID(workflow_id):
            assert writer() == "done"
        assert DBOS.retrieve_workflow(workflow_id).get_status().status == "SUCCESS"
        assert datasource_checkpoints(first, workflow_id) == [1]
        assert datasource_checkpoints(second, workflow_id) == []


def hand_off(dbos: DBOS, workflow_id: str) -> None:
    """Give the workflow to another execution, as a recovery or resume would."""
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .where(SystemSchema.workflow_status.c.workflow_uuid == workflow_id)
            .values(owner_xid="another-execution")
        )


def record_cleanups(
    ds: Any, results: List[bool], monkeypatch: pytest.MonkeyPatch
) -> None:
    real_delete = ds._delete_checkpoints_if_owner

    if isinstance(ds, AsyncSQLAlchemyDatasource):

        async def recording_delete_async(workflow_id: str, owner_xid: str) -> bool:
            results.append(await real_delete(workflow_id, owner_xid))
            return results[-1]

        monkeypatch.setattr(ds, "_delete_checkpoints_if_owner", recording_delete_async)
        return

    def recording_delete(workflow_id: str, owner_xid: str) -> bool:
        results.append(real_delete(workflow_id, owner_xid))
        return results[-1]

    monkeypatch.setattr(ds, "_delete_checkpoints_if_owner", recording_delete)


def test_a_stale_execution_keeps_datasource_checkpoints(
    config: DBOSConfig,
    cleanup_test_databases: None,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An execution that lost the workflow before completing rolls its delete back,
    since the checkpoints may be the new owner's only record of a transaction."""
    with launched_with_datasources(config, tmp_path, 2) as (dbos, (first, second)):
        insert_first, insert_second = inserter(first), inserter(second)
        cleanups: List[bool] = []
        record_cleanups(first, cleanups, monkeypatch)
        record_cleanups(second, cleanups, monkeypatch)

        @DBOS.workflow()
        def writer() -> str:
            first.run_tx_step(None, insert_first, "a")
            second.run_tx_step(None, insert_second, "b")
            hand_off(dbos, DBOS.workflow_id or "")
            return "done"

        handle = DBOS.start_workflow(writer)
        workflow_id = handle.workflow_id

        def cleanup_ran() -> None:
            assert cleanups

        retry_until_success(cleanup_ran, interval=0.1, max_attempts=100)
        # Rolled back on the first datasource, which stops the cleanup there.
        assert cleanups == [False]
        assert datasource_checkpoints(first, workflow_id) == [1]
        assert datasource_checkpoints(second, workflow_id) == [2]
        # Release the parked execution.
        DBOS.cancel_workflow(workflow_id)
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            handle.get_result()


@pytest.mark.asyncio
async def test_a_stale_execution_keeps_async_datasource_checkpoints(
    config: DBOSConfig,
    cleanup_test_databases: None,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with launched_with_async_datasources(config, tmp_path, 1) as (dbos, (ds,)):

        async def insert(v: str) -> str:
            await ds.sql_session().execute(
                sa.text("INSERT INTO rows (v) VALUES (:v)"), {"v": v}
            )
            return v

        cleanups: List[bool] = []
        record_cleanups(ds, cleanups, monkeypatch)

        @DBOS.workflow()
        async def writer() -> str:
            await ds.run_tx_step_async(None, insert, "a")
            hand_off(dbos, DBOS.workflow_id or "")
            return "done"

        handle = await DBOS.start_workflow_async(writer)
        workflow_id = handle.workflow_id

        def cleanup_ran() -> None:
            assert cleanups

        await retry_until_success_async(cleanup_ran, interval=0.1, max_attempts=100)
        assert cleanups == [False]
        assert await datasource_checkpoints_async(ds, workflow_id) == [1]
        await DBOS.cancel_workflow_async(workflow_id)
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            await handle.get_result()


def test_cleanup_skips_datasources_the_workflow_never_called(
    config: DBOSConfig,
    cleanup_test_databases: None,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with launched_with_datasources(config, tmp_path, 2) as (dbos, (first, second)):
        insert_second = inserter(second)
        first_cleanups: List[bool] = []
        second_cleanups: List[bool] = []
        record_cleanups(first, first_cleanups, monkeypatch)
        record_cleanups(second, second_cleanups, monkeypatch)

        @DBOS.workflow()
        def writer() -> str:
            second.run_tx_step(None, insert_second, "b")
            return "done"

        @DBOS.workflow()
        def idle() -> str:
            return "idle"

        workflow_id = str(uuid.uuid4())
        with SetWorkflowID(workflow_id):
            assert writer() == "done"
        assert idle() == "idle"
        assert first_cleanups == []
        assert second_cleanups == [True]
        assert datasource_checkpoints(second, workflow_id) == []


@pytest.mark.asyncio
async def test_async_cleanup_needs_no_spare_executor_thread(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """The cleanup runs on the workflow's loop, so it cannot pin an executor thread
    while waiting on work that needs one: a single thread is enough to complete."""
    one_thread: DBOSConfig = {**config, "max_executor_threads": 1}
    async with launched_with_async_datasources(one_thread, tmp_path, 1) as (
        dbos,
        (ds,),
    ):

        async def insert(v: str) -> str:
            await ds.sql_session().execute(
                sa.text("INSERT INTO rows (v) VALUES (:v)"), {"v": v}
            )
            return v

        @DBOS.workflow()
        async def writer() -> str:
            await ds.run_tx_step_async(None, insert, "a")
            return "done"

        workflow_id = str(uuid.uuid4())
        with SetWorkflowID(workflow_id):
            assert await asyncio.wait_for(writer(), 30) == "done"
        assert await datasource_checkpoints_async(ds, workflow_id) == []
        assert await table_rows_async(ds.engine) == ["a"]


def test_recovery_clears_an_earlier_executions_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """A recovered execution replays every step from the system database, yet still
    counts the datasources it called and clears what the earlier execution left."""
    with launched_with_datasources(config, tmp_path, 1) as (dbos, (ds,)):
        insert = inserter(ds)

        @DBOS.workflow()
        def writer() -> str:
            ds.run_tx_step(None, insert, "a")
            return "done"

        workflow_id = str(uuid.uuid4())
        with keep_datasource_checkpoints(), SetWorkflowID(workflow_id):
            assert writer() == "done"
        assert datasource_checkpoints(ds, workflow_id) == [1]

        set_workflow_status(dbos._sys_db, workflow_id, "PENDING")
        handles = DBOS._recover_pending_workflows()
        assert [h.workflow_id for h in handles] == [workflow_id]
        assert handles[0].get_result() == "done"
        assert table_rows(ds.engine) == ["a"]
        assert datasource_checkpoints(ds, workflow_id) == []


#######################################
## Batch rewind
#######################################


def three_step_workflow() -> Any:
    @DBOS.step()
    def counted(name: str) -> int:
        return run_count(name)

    @DBOS.workflow()
    def three_steps(name: str) -> List[int]:
        return [counted(f"{name}.a"), counted(f"{name}.b"), counted(f"{name}.c")]

    return three_steps


def test_batch_rewind_reruns_each_workflow_from_its_own_start_step(
    dbos: DBOS,
) -> None:
    three_steps = three_step_workflow()
    DBOS.register_queue("batch_partitioned", partition_concurrency=1)
    DBOS.register_queue("batch_plain")

    partitioned_id, plain_id = str(uuid.uuid4()), str(uuid.uuid4())
    with SetEnqueueOptions(queue_partition_key="pk"), SetWorkflowID(partitioned_id):
        DBOS.enqueue_workflow("batch_partitioned", three_steps, "p").get_result()
    with SetWorkflowID(plain_id):
        DBOS.enqueue_workflow("batch_plain", three_steps, "q").get_result()

    dbos._rewind_workflows([partitioned_id, plain_id], [2, 3])

    # Same IDs, and only the steps from each workflow's own Start Step ran again.
    assert DBOS.retrieve_workflow(partitioned_id).get_result() == [1, 2, 2]
    assert DBOS.retrieve_workflow(plain_id).get_result() == [1, 1, 2]
    assert [s["function_id"] for s in DBOS.list_workflow_steps(partitioned_id)] == [
        1,
        2,
        3,
    ]

    # With no queue given, each kept its own queue and partition key.
    partitioned = DBOS.retrieve_workflow(partitioned_id).get_status()
    assert partitioned.queue_name == "batch_partitioned"
    assert partitioned.queue_partition_key == "pk"
    plain = DBOS.retrieve_workflow(plain_id).get_status()
    assert plain.queue_name == "batch_plain"
    assert plain.queue_partition_key is None


@pytest.mark.parametrize("unfinished", ["PENDING", "ENQUEUED", "DELAYED", "SUSPENDED"])
def test_batch_rewind_refuses_an_unfinished_workflow(
    dbos: DBOS, unfinished: str
) -> None:
    three_steps = three_step_workflow()
    finished_id = start(three_steps, f"finished-{unfinished}")
    unfinished_id = start(three_steps, f"unfinished-{unfinished}")
    set_workflow_status(dbos._sys_db, unfinished_id, unfinished)

    with pytest.raises(DBOSException, match=f"Cannot rewind {unfinished_id}"):
        dbos._rewind_workflows([finished_id, unfinished_id], [1, 1])

    # Nothing changed, not even for the finished workflow.
    assert DBOS.retrieve_workflow(finished_id).get_status().status == "SUCCESS"
    assert len(DBOS.list_workflow_steps(finished_id)) == 3
    assert runs[f"finished-{unfinished}.a"] == 1
    assert DBOS.retrieve_workflow(unfinished_id).get_status().status == unfinished
    assert len(DBOS.list_workflow_steps(unfinished_id)) == 3


def test_batch_rewind_refuses_a_missing_workflow(dbos: DBOS) -> None:
    three_steps = three_step_workflow()
    finished_id = start(three_steps, "finished-missing")
    missing_id = str(uuid.uuid4())

    with pytest.raises(DBOSNonExistentWorkflowError, match=missing_id):
        dbos._rewind_workflows([finished_id, missing_id], [2, 2])

    assert DBOS.retrieve_workflow(finished_id).get_status().status == "SUCCESS"
    assert len(DBOS.list_workflow_steps(finished_id)) == 3
    assert runs["finished-missing.b"] == 1


def test_batch_rewind_checks_every_workflow_before_dropping_datasource_checkpoints(
    config: DBOSConfig, cleanup_test_databases: None, tmp_path: Any
) -> None:
    """Checkpoints are deleted outside the system database transaction, so a batch
    that will be refused must not delete any, even those of a workflow it reaches
    before the one that refuses it."""
    with launched_with_datasources(config, tmp_path, 1, keep_checkpoints=True) as (
        dbos,
        (ds,),
    ):
        insert = inserter(ds)

        @DBOS.workflow()
        def writer(name: str) -> int:
            ds.run_tx_step(None, insert, name)
            return run_count(name)

        # The batch goes in ID order, so the finished workflow comes first.
        finished_id, unfinished_id = f"a-{uuid.uuid4()}", f"z-{uuid.uuid4()}"
        with SetWorkflowID(finished_id):
            writer("finished")
        with SetWorkflowID(unfinished_id):
            writer("unfinished")
        set_workflow_status(dbos._sys_db, unfinished_id, "PENDING")

        with pytest.raises(DBOSException, match=f"Cannot rewind {unfinished_id}"):
            dbos._rewind_workflows([finished_id, unfinished_id], [1, 1])
        assert datasource_checkpoints(ds, finished_id) == [1]
        assert datasource_checkpoints(ds, unfinished_id) == [1]

        missing_id = f"z-{uuid.uuid4()}"
        with pytest.raises(DBOSNonExistentWorkflowError, match=missing_id):
            dbos._rewind_workflows([finished_id, missing_id], [1, 1])
        assert datasource_checkpoints(ds, finished_id) == [1]

        # Once both are finished, the batch drops their checkpoints, so each
        # transaction runs again rather than replaying its checkpoint.
        set_workflow_status(dbos._sys_db, unfinished_id, "ERROR")
        dbos._rewind_workflows([finished_id, unfinished_id], [1, 1])
        assert DBOS.retrieve_workflow(finished_id).get_result() == 2
        assert DBOS.retrieve_workflow(unfinished_id).get_result() == 2
        assert table_rows(ds.engine) == [
            "finished",
            "finished",
            "unfinished",
            "unfinished",
        ]


def test_batch_rewind_is_one_transaction(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A workflow whose status changes after the batch read it refuses the batch, as
    it refuses a single rewind, and undoes the rewinds the batch already made."""
    three_steps = three_step_workflow()
    first_id, second_id = f"a-{uuid.uuid4()}", f"z-{uuid.uuid4()}"
    with SetWorkflowID(first_id):
        three_steps("txn-first")
    with SetWorkflowID(second_id):
        three_steps("txn-second")

    sys_db = dbos._sys_db
    rewind_one = sys_db._rewind_workflow_txn

    def status_changes_first(c: Any, workflow_id: str, *args: Any, **kw: Any) -> None:
        if workflow_id == second_id:
            # As if the workflow were resumed between the read and its rewind.
            c.execute(
                sa.update(SystemSchema.workflow_status)
                .where(SystemSchema.workflow_status.c.workflow_uuid == second_id)
                .values(status="ENQUEUED")
            )
        rewind_one(c, workflow_id, *args, **kw)

    monkeypatch.setattr(sys_db, "_rewind_workflow_txn", status_changes_first)
    with pytest.raises(DBOSException, match="changed status while being rewound"):
        dbos._rewind_workflows([first_id, second_id], [2, 2])
    monkeypatch.undo()

    # The first workflow's rewind was rolled back with the rest.
    for workflow_id in (first_id, second_id):
        assert DBOS.retrieve_workflow(workflow_id).get_status().status == "SUCCESS"
        assert len(DBOS.list_workflow_steps(workflow_id)) == 3
    assert DBOS.retrieve_workflow(first_id).get_result() == [1, 1, 1]
    assert runs["txn-first.b"] == 1


def test_batch_rewind_keeps_or_overrides_version_and_queue(dbos: DBOS) -> None:
    three_steps = three_step_workflow()
    DBOS.register_queue("batch_override", partition_concurrency=1)
    elsewhere_id = start(three_steps, "elsewhere")
    here_id = start(three_steps, "here")
    running_version = DBOS.retrieve_workflow(here_id).get_status().app_version

    # Stamp one workflow with a version nothing runs, so it stays ENQUEUED.
    DBOS.rewind_workflow(
        elsewhere_id, start_step=3, application_version="not-this-deployment"
    )
    DBOS.cancel_workflow(elsewhere_id)

    # Given no version, each keeps its own: only the other one runs again.
    dbos._rewind_workflows([elsewhere_id, here_id], [3, 3])
    assert DBOS.retrieve_workflow(here_id).get_result() == [1, 1, 2]
    elsewhere = DBOS.retrieve_workflow(elsewhere_id).get_status()
    assert elsewhere.app_version == "not-this-deployment"
    assert elsewhere.status == "ENQUEUED"
    DBOS.cancel_workflow(elsewhere_id)

    # A version and queue given apply to every workflow in the batch.
    dbos._rewind_workflows(
        [elsewhere_id, here_id],
        [3, 3],
        application_version=running_version,
        queue_name="batch_override",
        queue_partition_key="repair",
    )
    assert DBOS.retrieve_workflow(elsewhere_id).get_result() == [1, 1, 2]
    assert DBOS.retrieve_workflow(here_id).get_result() == [1, 1, 3]
    for workflow_id in (elsewhere_id, here_id):
        status = DBOS.retrieve_workflow(workflow_id).get_status()
        assert status.app_version == running_version
        assert status.queue_name == "batch_override"
        assert status.queue_partition_key == "repair"


def test_batch_rewind_validates_and_dedupes_its_inputs(dbos: DBOS) -> None:
    three_steps = three_step_workflow()
    workflow_id = start(three_steps, "inputs")

    # An empty batch changes nothing.
    dbos._rewind_workflows([], [])

    # A start step below 1, or lists of different lengths, refuse the batch
    # before anything changes.
    with pytest.raises(ValueError, match="must be >= 1"):
        dbos._rewind_workflows([workflow_id], [0])
    with pytest.raises(ValueError, match="same length"):
        dbos._rewind_workflows([workflow_id], [1, 2])
    assert DBOS.retrieve_workflow(workflow_id).get_status().status == "SUCCESS"
    assert runs["inputs.a"] == 1

    # A workflow listed twice is rewound once, from its first listing's step.
    dbos._rewind_workflows([workflow_id, workflow_id], [2, 3])
    assert DBOS.retrieve_workflow(workflow_id).get_result() == [1, 2, 2]

import asyncio
import gc
import inspect
import itertools
import json
import multiprocessing
import multiprocessing.synchronize
import os
import random
import re
import subprocess
import threading
import time
import types
import uuid
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, cast

import pytest
import sqlalchemy as sa
from pydantic import BaseModel
from sqlalchemy import event as sa_event
from sqlalchemy.exc import DBAPIError, OperationalError

from dbos import (
    DBOS,
    DBOSClient,
    DBOSConfig,
    DBOSConfiguredInstance,
    DBOSContextSetAuth,
    EnqueueOptions,
    Queue,
    SetEnqueueOptions,
    SetWorkflowAttributes,
    SetWorkflowID,
    SetWorkflowTimeout,
    WorkflowHandle,
    _core,
)
from dbos._context import assert_current_dbos_context, get_workflow_start_options
from dbos._core import prepare_enqueued_workflow
from dbos._dbos import WorkflowHandleAsync
from dbos._debug_trigger import DebugAction, DebugTriggers
from dbos._error import (
    DBOSAwaitedWorkflowCancelledError,
    DBOSException,
    DBOSQueueDeduplicatedError,
)
from dbos._queue import (
    _INTERNAL_QUEUE_CONSTRUCTION,
    queue_worker_thread,
)
from dbos._schemas.system_database import SystemSchema
from dbos._shard_keys import scoped_shard_key
from dbos._sys_db import DequeueStopReason, WorkflowStatusString
from dbos._sys_db_postgres import PostgresSystemDatabase
from dbos._utils import INTERNAL_QUEUE_NAME, GlobalParams
from tests.conftest import (
    default_config,
    driver_error,
    explain_with_index_scans_only,
    imprecise_timestamps,
    queue_entries_are_cleaned_up,
    retry_until_success,
    retry_until_success_async,
    set_workflow_status,
    using_sharding,
    using_sqlite,
    wait_for_listener,
)


def legacy_queue_columns(dbos: DBOS, name: str) -> tuple[bool, bool]:
    """Read (priority_enabled, partition_queue) straight from the row. DBOS no longer
    reads these columns, but other SDKs sharing the system database do."""
    with dbos._sys_db.engine.begin() as c:
        row = c.execute(
            sa.select(
                SystemSchema.queues.c.priority_enabled,
                SystemSchema.queues.c.partition_queue,
            ).where(SystemSchema.queues.c.name == name)
        ).one()
    return bool(row[0]), bool(row[1])


def unpolled_queue(name: str, **kwargs: Any) -> Queue:
    """A Queue value object with no database row, so no worker thread drains it.
    Lets a test drive the dequeue path directly against rows it inserted."""
    return Queue(
        name, database_backed_queue=True, token=_INTERNAL_QUEUE_CONSTRUCTION, **kwargs
    )


def result_within_30s(handle: WorkflowHandle[Any]) -> Any:
    """get_result that fails, rather than hangs, if the workflow does not succeed in 30s."""

    def succeeded() -> None:
        assert handle.get_status().status == WorkflowStatusString.SUCCESS.value

    retry_until_success(succeeded, interval=0.05, max_attempts=600)
    return handle.get_result()


def count_polls(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, queue_name: str
) -> Callable[[int], None]:
    """Counts polls of queue_name, as each reads the worker's load once.
    Returns a function that waits for n polls begun after it is called."""
    polls = threading.Semaphore(0)
    real_count = dbos._active_workflows_set.count_for_queue

    def counting(name: str) -> int:
        count = real_count(name)
        if name == queue_name:
            polls.release()
        return count

    monkeypatch.setattr(dbos._active_workflows_set, "count_for_queue", counting)

    def wait_for_polls(n: int) -> None:
        while polls.acquire(blocking=False):
            pass
        for _ in range(n):
            assert polls.acquire(timeout=30)

    return wait_for_polls


def test_simple_queue(dbos: DBOS) -> None:
    wf_counter: int = 0
    step_counter: int = 0

    wfid = str(uuid.uuid4())

    @DBOS.workflow()
    def test_workflow(var1: str, var2: str) -> str:
        assert DBOS.workflow_id == wfid
        nonlocal wf_counter
        wf_counter += 1
        var1 = test_step(var1)
        return var1 + var2

    @DBOS.step()
    def test_step(var: str) -> str:
        nonlocal step_counter
        step_counter += 1
        return var + "d"

    DBOS.register_queue("test_queue")

    with SetWorkflowID(wfid):
        handle = DBOS.enqueue_workflow("test_queue", test_workflow, "abc", "123")
    assert handle.get_result() == "abcd123"
    with SetWorkflowID(wfid):
        assert test_workflow("abc", "123") == "abcd123"
    assert wf_counter == 1
    assert step_counter == 1

    # Verify started_at_epoch_ms is set correctly
    status = handle.get_status()
    assert status.dequeued_at and status.created_at
    # Both are database-stamped, so a second-resolution clock can land the enqueue and its dequeue on one tick.
    if imprecise_timestamps():
        assert status.dequeued_at >= status.created_at
    else:
        assert status.dequeued_at > status.created_at


def test_queue_cannot_be_constructed(dbos: DBOS) -> None:
    """Queue is exported as a type, but only DBOS can build one: a queue comes
    from DBOS.register_queue or DBOS.retrieve_queue."""
    with pytest.raises(DBOSException, match="cannot be constructed directly"):
        Queue("constructed_queue")
    # Nor by guessing at the construction token.
    with pytest.raises(DBOSException, match="cannot be constructed directly"):
        Queue("constructed_queue", token=True)


def test_internal_queue_names_are_reserved(dbos: DBOS) -> None:
    """A user queue cannot claim a name DBOS uses for one of its own queues."""
    with pytest.raises(ValueError, match="is reserved"):
        DBOS.register_queue(INTERNAL_QUEUE_NAME)


def test_queue_crud(dbos: DBOS) -> None:
    queue_name = f"test_crud_queue_{uuid.uuid4()}"

    # retrieve_queue returns None when nothing is registered.
    assert DBOS.retrieve_queue(queue_name) is None
    # list_queues returns no rows when nothing is registered.
    assert DBOS.list_queues() == []

    # register_queue persists a fully configured queue.
    registered = DBOS.register_queue(
        queue_name,
        global_concurrency=10,
        limiter={"limit": 5, "period": 1.5},
        worker_concurrency=2,
        partition_concurrency=4,
        partition_worker_concurrency=2,
        partition_limiter={"limit": 3, "period": 1.0},
        polling_interval_sec=2.5,
    )
    assert registered.name == queue_name
    assert registered.database_backed_queue is True

    # retrieve_queue reconstructs the queue from the database.
    retrieved = DBOS.retrieve_queue(queue_name)
    assert retrieved is not None
    # list_queues reports the same configuration as retrieve_queue.
    listed = DBOS.list_queues()
    assert [q.name for q in listed] == [queue_name]
    for q in [retrieved, listed[0]]:
        assert q is not None
        assert q.name == queue_name
        assert q.global_concurrency == 10
        assert q.worker_concurrency == 2
        assert q.limiter == {"limit": 5, "period": 1.5}
        assert q.partition_concurrency == 4
        assert q.partition_worker_concurrency == 2
        assert q.partition_limiter == {"limit": 3, "period": 1.0}
        assert q.polling_interval_sec == 2.5
        assert q.database_backed_queue is True

    # Priority is always on, and the partition_* limits make the queue partitioned.
    assert legacy_queue_columns(dbos, queue_name) == (True, True)

    # on_conflict="never_update" leaves the existing row alone.
    DBOS.register_queue(queue_name, concurrency=99, on_conflict="never_update")
    retrieved = DBOS.retrieve_queue(queue_name)
    assert retrieved is not None
    assert retrieved.concurrency == 10
    assert retrieved.limiter == {"limit": 5, "period": 1.5}

    # on_conflict="always_update" overwrites every column.
    DBOS.register_queue(queue_name, concurrency=20, on_conflict="always_update")
    retrieved = DBOS.retrieve_queue(queue_name)
    assert retrieved is not None
    assert retrieved.concurrency == 20
    assert retrieved.worker_concurrency is None
    assert retrieved.limiter is None
    assert retrieved.polling_interval_sec == 1.0
    # Every per-partition limit is cleared too, un-partitioning the queue.
    assert retrieved.partition_concurrency is None
    assert retrieved.partition_worker_concurrency is None
    assert retrieved.partition_limiter is None
    # Clearing them clears the derived column, and priority stays on.
    assert legacy_queue_columns(dbos, queue_name) == (True, False)

    # on_conflict="update_if_latest_version" updates when the running version
    # is the latest registered version.
    DBOS.register_queue(
        queue_name, concurrency=30, on_conflict="update_if_latest_version"
    )
    retrieved = DBOS.retrieve_queue(queue_name)
    assert retrieved is not None
    assert retrieved.concurrency == 30

    # If a newer application version exists, update_if_latest_version no-ops.
    newer_version = f"newer-{uuid.uuid4()}"
    dbos._sys_db.create_application_version(newer_version)
    dbos._sys_db.update_application_version_timestamp(
        newer_version, int(time.time() * 1000) + 1_000_000
    )
    DBOS.register_queue(
        queue_name, concurrency=999, on_conflict="update_if_latest_version"
    )
    retrieved = DBOS.retrieve_queue(queue_name)
    assert retrieved is not None
    assert retrieved.concurrency == 30


def test_queue_dynamic_config(dbos: DBOS) -> None:
    queue_name = f"test_dyn_queue_{uuid.uuid4()}"
    queue = DBOS.register_queue(
        queue_name,
        concurrency=4,
        worker_concurrency=2,
        polling_interval_sec=1.0,
    )
    assert legacy_queue_columns(dbos, queue_name) == (True, False)

    # Setters write to the database; getters read from it.
    queue.set_global_concurrency(8)
    queue.set_worker_concurrency(3)
    queue.set_limiter({"limit": 7, "period": 2.0})
    queue.set_partition_concurrency(6)
    queue.set_partition_worker_concurrency(2)
    queue.set_partition_limiter({"limit": 4, "period": 3.0})
    queue.set_polling_interval_sec(0.5)

    fresh = DBOS.retrieve_queue(queue_name)
    for q in [queue, fresh]:
        assert q is not None
        assert q.global_concurrency == 8
        assert q.worker_concurrency == 3
        assert q.limiter == {"limit": 7, "period": 2.0}
        assert q.partition_concurrency == 6
        assert q.partition_worker_concurrency == 2
        assert q.partition_limiter == {"limit": 4, "period": 3.0}
        assert q.polling_interval_sec == 0.5
    # Setting a per-partition limit partitions the queue for the other SDKs too.
    assert legacy_queue_columns(dbos, queue_name) == (True, True)

    # Setters validate. worker_concurrency cannot exceed concurrency.
    with pytest.raises(ValueError):
        queue.set_worker_concurrency(100)
    # A per-partition limit cannot exceed its queue-wide counterpart either.
    with pytest.raises(ValueError):
        queue.set_partition_concurrency(100)
    with pytest.raises(ValueError):
        queue.set_partition_worker_concurrency(100)
    # Nor can partition_concurrency drop below the per-worker limit it bounds.
    with pytest.raises(ValueError, match="greater than or equal to"):
        queue.set_partition_concurrency(1)
    # Both per-partition limits are floored at 1.
    with pytest.raises(ValueError, match="at least 1"):
        queue.set_partition_worker_concurrency(0)
    with pytest.raises(ValueError, match="at least 1"):
        queue.set_partition_concurrency(0)
    # polling_interval must be positive.
    with pytest.raises(ValueError):
        queue.set_polling_interval_sec(0.0)

    # Every per-partition limit can be cleared, un-partitioning the queue. The derived
    # column tracks the limits, so it only clears with the last of them.
    queue.set_partition_concurrency(None)
    queue.set_partition_limiter(None)
    assert legacy_queue_columns(dbos, queue_name) == (True, True)
    queue.set_partition_worker_concurrency(None)
    assert legacy_queue_columns(dbos, queue_name) == (True, False)
    unpartitioned = DBOS.retrieve_queue(queue_name)
    assert unpartitioned is not None
    assert unpartitioned.partition_concurrency is None
    assert unpartitioned.partition_worker_concurrency is None
    assert unpartitioned.partition_limiter is None

    # Limiter can be cleared.
    queue.set_limiter(None)
    q = DBOS.retrieve_queue(queue_name)
    assert q is not None
    assert q.limiter is None

    # set_concurrency / set_worker_concurrency refresh from the database before
    # cross-field validation, so a stale local cache cannot let a contradictory
    # configuration slip through.
    one = DBOS.retrieve_queue(queue_name)
    two = DBOS.retrieve_queue(queue_name)
    assert one is not None and two is not None
    one.set_concurrency(10)
    one.set_worker_concurrency(5)
    # ``two`` still has the old cached values, but its setter must consult the
    # database before rejecting an inconsistent change.
    with pytest.raises(ValueError):
        two.set_concurrency(2)
    with pytest.raises(ValueError):
        two.set_worker_concurrency(20)

    # DBOS's internal queues are in-memory: they read their local fields rather
    # than the database, and have no row for a setter to write.
    internal = dbos._registry.get_internal_queue()
    assert internal.concurrency is None
    with pytest.raises(DBOSException):
        internal.set_concurrency(5)


@pytest.mark.parametrize(
    "kwargs,message",
    [
        # A deprecated argument cannot be combined with the one replacing it.
        ({"concurrency": 1, "global_concurrency": 1}, "only one of them"),
        # A per-partition limit above its queue-wide counterpart could never bind.
        (
            {"global_concurrency": 1, "partition_concurrency": 2},
            "greater than or equal",
        ),
        (
            {"worker_concurrency": 1, "partition_worker_concurrency": 2},
            "greater than or equal",
        ),
        (
            {"partition_concurrency": 1, "partition_worker_concurrency": 2},
            "greater than or equal",
        ),
        (
            {"global_concurrency": 1, "partition_worker_concurrency": 2},
            "greater than or equal",
        ),
        # Malformed limits are rejected the same way their queue-wide counterparts are.
        ({"partition_concurrency": 0}, "at least 1"),
        ({"partition_worker_concurrency": 0}, "at least 1"),
        ({"partition_limiter": {"limit": 1}}, "both 'limit' and 'period'"),
    ],
)
def test_partition_limit_validation(
    dbos: DBOS, kwargs: dict[str, Any], message: str
) -> None:
    """Configurations whose limits could never bind, or that mix a deprecated option
    with the one replacing it, are rejected before the queue exists."""
    with pytest.raises(ValueError, match=message):
        DBOS.register_queue(f"invalid_{uuid.uuid4()}", **kwargs)


def test_client_queue_crud(dbos: DBOS, client: DBOSClient) -> None:
    queue_name = f"test_client_queue_{uuid.uuid4()}"

    # retrieve_queue returns None for an unknown queue.
    assert client.retrieve_queue(queue_name) is None
    # list_queues returns no rows when nothing is registered.
    assert client.list_queues() == []

    # register_queue persists configuration without depending on the DBOS
    # singleton's _sys_db.
    queue = client.register_queue(
        queue_name,
        global_concurrency=4,
        limiter={"limit": 5, "period": 1.5},
        worker_concurrency=2,
        polling_interval_sec=2.5,
    )
    assert queue.name == queue_name
    assert queue.database_backed_queue is True
    assert queue._client_system_database is client._sys_db

    # Getters route through the client's SystemDatabase.
    retrieved = client.retrieve_queue(queue_name)
    assert retrieved is not None
    assert retrieved._client_system_database is client._sys_db
    assert retrieved.concurrency == 4
    assert retrieved.worker_concurrency == 2
    assert retrieved.limiter == {"limit": 5, "period": 1.5}
    assert retrieved.polling_interval_sec == 2.5

    # list_queues returns queues bound to the client's SystemDatabase.
    listed = client.list_queues()
    assert [q.name for q in listed] == [queue_name]
    only = listed[0]
    assert only._client_system_database is client._sys_db
    assert only.concurrency == 4
    assert only.worker_concurrency == 2
    assert only.limiter == {"limit": 5, "period": 1.5}
    assert only.polling_interval_sec == 2.5

    # Setters write through the client's SystemDatabase too.
    retrieved.set_concurrency(8)
    fresh = DBOS.retrieve_queue(queue_name)
    assert fresh is not None
    assert fresh.concurrency == 8

    # Enqueueing on a client-bound queue is forbidden.
    @DBOS.workflow()
    def echo(x: int) -> int:
        return x

    with pytest.raises(DBOSException):
        retrieved.enqueue(echo, 42)

    # Speed up the worker so the test finishes quickly, then enqueue through
    # the DBOS singleton onto the client-registered queue and verify it runs.
    retrieved.set_polling_interval_sec(0.1)
    handle = DBOS.enqueue_workflow(queue_name, echo, 42)
    assert handle.get_result() == 42
    assert handle.get_status().queue_name == queue_name

    # Clients have no application version, so update_if_latest_version is
    # rejected.
    with pytest.raises(DBOSException):
        client.register_queue(
            queue_name, concurrency=1, on_conflict="update_if_latest_version"
        )

    # The default for clients is always_update: re-registering with new
    # config overwrites the existing row.
    client.register_queue(queue_name, concurrency=99)
    overwritten = DBOS.retrieve_queue(queue_name)
    assert overwritten is not None
    assert overwritten.concurrency == 99

    # delete_queue removes the row; subsequent retrievals return None and
    # deleting again is a harmless no-op.
    client.delete_queue(queue_name)
    assert client.retrieve_queue(queue_name) is None
    assert DBOS.retrieve_queue(queue_name) is None
    client.delete_queue(queue_name)

    # Clients register per-partition limits too, on their own queue: the one above is
    # enqueued to, and a partitioned queue would reject those keyless enqueues.
    partitioned_name = f"test_client_partitioned_{uuid.uuid4()}"
    partitioned = client.register_queue(
        partitioned_name,
        partition_concurrency=2,
        partition_worker_concurrency=1,
        partition_limiter={"limit": 2, "period": 1.0},
    )
    for q in [partitioned, client.retrieve_queue(partitioned_name)]:
        assert q is not None
        assert q.partition_concurrency == 2
        assert q.partition_worker_concurrency == 1
        assert q.partition_limiter == {"limit": 2, "period": 1.0}


@pytest.mark.asyncio
async def test_queue_crud_async(dbos: DBOS) -> None:
    queue_name = f"test_crud_async_queue_{uuid.uuid4()}"

    # retrieve_queue_async returns None when nothing is registered.
    assert await DBOS.retrieve_queue_async(queue_name) is None
    # list_queues_async returns no rows when nothing is registered.
    assert await DBOS.list_queues_async() == []

    # register_queue_async persists a fully configured queue.
    registered = await DBOS.register_queue_async(
        queue_name,
        global_concurrency=10,
        limiter={"limit": 5, "period": 1.5},
        worker_concurrency=2,
        partition_concurrency=4,
        partition_worker_concurrency=2,
        partition_limiter={"limit": 3, "period": 1.0},
        polling_interval_sec=2.5,
    )
    assert registered.name == queue_name
    assert registered.database_backed_queue is True

    retrieved = await DBOS.retrieve_queue_async(queue_name)
    listed = await DBOS.list_queues_async()
    assert [q.name for q in listed] == [queue_name]
    for q in [retrieved, listed[0]]:
        assert q is not None
        assert await q.get_global_concurrency_async() == 10
        assert await q.get_worker_concurrency_async() == 2
        assert await q.get_limiter_async() == {"limit": 5, "period": 1.5}
        assert await q.get_partition_concurrency_async() == 4
        assert await q.get_partition_worker_concurrency_async() == 2
        assert await q.get_partition_limiter_async() == {"limit": 3, "period": 1.0}
        assert await q.get_polling_interval_sec_async() == 2.5
        assert q.database_backed_queue is True

    # Async setters write to the database; async getters see the change.
    assert retrieved is not None
    await retrieved.set_global_concurrency_async(8)
    await retrieved.set_worker_concurrency_async(3)
    await retrieved.set_limiter_async({"limit": 7, "period": 2.0})
    await retrieved.set_partition_concurrency_async(6)
    await retrieved.set_partition_worker_concurrency_async(2)
    await retrieved.set_partition_limiter_async({"limit": 4, "period": 3.0})
    await retrieved.set_polling_interval_sec_async(0.5)

    fresh = await DBOS.retrieve_queue_async(queue_name)
    assert fresh is not None
    assert await fresh.get_global_concurrency_async() == 8
    assert await fresh.get_worker_concurrency_async() == 3
    assert await fresh.get_limiter_async() == {"limit": 7, "period": 2.0}
    assert await fresh.get_partition_concurrency_async() == 6
    assert await fresh.get_partition_worker_concurrency_async() == 2
    assert await fresh.get_partition_limiter_async() == {"limit": 4, "period": 3.0}
    assert await fresh.get_polling_interval_sec_async() == 0.5

    # Async setters validate. worker_concurrency cannot exceed concurrency.
    with pytest.raises(ValueError):
        await retrieved.set_worker_concurrency_async(100)
    # polling_interval must be positive.
    with pytest.raises(ValueError):
        await retrieved.set_polling_interval_sec_async(0.0)

    # Limiter can be cleared via async setter.
    await retrieved.set_limiter_async(None)
    cleared = await DBOS.retrieve_queue_async(queue_name)
    assert cleared is not None
    assert await cleared.get_limiter_async() is None

    # Sync DBOS.register_queue / retrieve_queue / delete_queue / list_queues
    # raise when called from a running event loop; async callers must use the
    # *_async variants.
    with pytest.raises(RuntimeError):
        DBOS.register_queue(queue_name)
    with pytest.raises(RuntimeError):
        DBOS.retrieve_queue(queue_name)
    with pytest.raises(RuntimeError):
        DBOS.delete_queue(queue_name)
    with pytest.raises(RuntimeError):
        DBOS.list_queues()

    # delete_queue_async removes the row; subsequent retrievals return None
    # and deleting again is a harmless no-op.
    await DBOS.delete_queue_async(queue_name)
    assert await DBOS.retrieve_queue_async(queue_name) is None
    await DBOS.delete_queue_async(queue_name)


@pytest.mark.asyncio
async def test_client_queue_crud_async(dbos: DBOS, client: DBOSClient) -> None:
    queue_name = f"test_client_async_queue_{uuid.uuid4()}"

    assert await client.retrieve_queue_async(queue_name) is None
    assert await client.list_queues_async() == []

    queue = await client.register_queue_async(
        queue_name,
        concurrency=4,
        limiter={"limit": 5, "period": 1.5},
        worker_concurrency=2,
        polling_interval_sec=2.5,
    )
    assert queue.name == queue_name
    assert queue.database_backed_queue is True
    assert queue._client_system_database is client._sys_db

    retrieved = await client.retrieve_queue_async(queue_name)
    assert retrieved is not None
    assert retrieved._client_system_database is client._sys_db
    assert await retrieved.get_concurrency_async() == 4
    assert await retrieved.get_worker_concurrency_async() == 2
    assert await retrieved.get_limiter_async() == {"limit": 5, "period": 1.5}
    assert await retrieved.get_polling_interval_sec_async() == 2.5

    # list_queues_async returns queues bound to the client's SystemDatabase.
    listed = await client.list_queues_async()
    assert [q.name for q in listed] == [queue_name]
    only = listed[0]
    assert only._client_system_database is client._sys_db
    assert await only.get_concurrency_async() == 4
    assert await only.get_worker_concurrency_async() == 2
    assert await only.get_limiter_async() == {"limit": 5, "period": 1.5}
    assert await only.get_polling_interval_sec_async() == 2.5

    await retrieved.set_concurrency_async(8)
    fresh = await DBOS.retrieve_queue_async(queue_name)
    assert fresh is not None
    assert await fresh.get_concurrency_async() == 8

    # Clients have no application version, so update_if_latest_version is
    # rejected for the async API too.
    with pytest.raises(DBOSException):
        await client.register_queue_async(
            queue_name, concurrency=1, on_conflict="update_if_latest_version"
        )

    await client.delete_queue_async(queue_name)
    assert await client.retrieve_queue_async(queue_name) is None


def test_enqueue_on_nonexistent_queue(dbos: DBOS) -> None:
    """``DBOS.enqueue_workflow`` on a non-existent queue does not raise; the
    workflow is recorded as ENQUEUED and starts running once the queue is
    registered."""
    queue_name = f"test_nonexistent_queue_{uuid.uuid4()}"

    @DBOS.workflow()
    def echo(x: int) -> int:
        return x

    handle = DBOS.enqueue_workflow(queue_name, echo, 7)

    # Nothing dispatches the workflow yet — it stays ENQUEUED.
    time.sleep(1.0)
    assert handle.get_status().status == WorkflowStatusString.ENQUEUED.value

    # Registering the queue brings up a worker that picks up the orphan.
    DBOS.register_queue(queue_name, polling_interval_sec=0.1)
    assert handle.get_result() == 7


def test_queue_delete_and_recreate(dbos: DBOS) -> None:
    """Create a queue, run a workflow on it, delete it, recreate it, and verify
    the recreated queue still processes workflows."""
    queue_name = f"test_delete_recreate_{uuid.uuid4()}"

    @DBOS.workflow()
    def echo(x: int) -> int:
        return x

    DBOS.register_queue(queue_name, polling_interval_sec=0.1)

    # Initial queue works.
    handle1 = DBOS.enqueue_workflow(queue_name, echo, 1)
    assert handle1.get_result() == 1

    # Delete the queue. Subsequent retrievals should return None.
    DBOS.delete_queue(queue_name)
    assert DBOS.retrieve_queue(queue_name) is None

    # Recreate the queue with a different config; the new row should be used.
    time.sleep(2)
    DBOS.register_queue(queue_name, concurrency=5, polling_interval_sec=0.1)
    recreated = DBOS.retrieve_queue(queue_name)
    assert recreated is not None
    assert recreated.concurrency == 5

    # The recreated queue still processes workflows.
    handle2 = DBOS.enqueue_workflow(queue_name, echo, 2)
    assert handle2.get_result() == 2

    DBOS.delete_queue(queue_name)


def test_dynamic_concurrency_takes_effect(dbos: DBOS) -> None:
    """Verify that updating a queue's concurrency at runtime is picked up by
    the worker thread on its next poll iteration.
    """
    queue_name = f"test_dyn_runtime_{uuid.uuid4()}"
    queue = DBOS.register_queue(queue_name, concurrency=1, polling_interval_sec=0.1)

    started = threading.Semaphore(0)
    release = threading.Event()

    @DBOS.workflow()
    def blocking() -> None:
        started.release()
        release.wait()

    handles = [DBOS.enqueue_workflow(queue_name, blocking) for _ in range(3)]

    # With concurrency=1, only one workflow should start.
    assert started.acquire(timeout=5)
    time.sleep(1.0)  # Plenty of poll iterations for a second to start (it shouldn't).
    assert not started.acquire(blocking=False)

    # Bump concurrency. The worker reloads from DB on its next iteration and
    # should immediately start the remaining two.
    queue.set_concurrency(3)
    assert started.acquire(timeout=5)
    assert started.acquire(timeout=5)

    # Release all three; everything completes.
    release.set()
    for handle in handles:
        handle.get_result()
    assert queue_entries_are_cleaned_up(dbos)


def test_one_at_a_time(dbos: DBOS) -> None:
    wf_counter = 0
    flag = False
    workflow_event = threading.Event()
    main_thread_event = threading.Event()

    @DBOS.workflow()
    def workflow_one() -> None:
        nonlocal wf_counter
        wf_counter += 1
        main_thread_event.set()
        workflow_event.wait()

    @DBOS.workflow()
    def workflow_two() -> None:
        nonlocal flag
        flag = True

    DBOS.register_queue("test_queue", concurrency=1)
    handle1 = DBOS.enqueue_workflow("test_queue", workflow_one)
    assert handle1.get_status().queue_name == "test_queue"
    handle2 = DBOS.enqueue_workflow("test_queue", workflow_two)

    main_thread_event.wait()
    time.sleep(2)  # Verify the other task isn't scheduled on subsequent poller ticks.
    assert not flag
    workflow_event.set()
    assert handle1.get_result() == None
    assert handle2.get_result() == None
    assert flag
    assert wf_counter == 1
    assert queue_entries_are_cleaned_up(dbos)


def test_one_at_a_time_with_limiter(dbos: DBOS) -> None:
    wf_counter = 0
    flag = False
    workflow_event = threading.Event()
    main_thread_event = threading.Event()

    @DBOS.workflow()
    def workflow_one() -> None:
        nonlocal wf_counter
        wf_counter += 1
        main_thread_event.set()
        workflow_event.wait()

    @DBOS.workflow()
    def workflow_two() -> None:
        nonlocal flag
        flag = True

    DBOS.register_queue("test_queue", concurrency=1, limiter={"limit": 10, "period": 1})
    handle1 = DBOS.enqueue_workflow("test_queue", workflow_one)
    handle2 = DBOS.enqueue_workflow("test_queue", workflow_two)

    main_thread_event.wait()
    time.sleep(2)  # Verify the other task isn't scheduled on subsequent poller ticks.
    assert not flag
    workflow_event.set()
    assert handle1.get_result() == None
    assert handle2.get_result() == None
    assert flag
    assert wf_counter == 1
    assert queue_entries_are_cleaned_up(dbos)


def test_queue_childwf(dbos: DBOS) -> None:
    DBOS.register_queue("child_queue", concurrency=3)

    @DBOS.workflow()
    def test_child_wf(val: str) -> str:
        DBOS.recv("release", 30)
        return val + "d"

    @DBOS.workflow()
    def test_workflow(var1: str, var2: str) -> str:
        wfh1 = DBOS.enqueue_workflow("child_queue", test_child_wf, var1)
        wfh2 = DBOS.enqueue_workflow("child_queue", test_child_wf, var2)
        wfh3 = DBOS.enqueue_workflow("child_queue", test_child_wf, var1)
        wfh4 = DBOS.enqueue_workflow("child_queue", test_child_wf, var2)

        DBOS.sleep(1)
        assert wfh4.get_status().status == "ENQUEUED"

        DBOS.send(wfh1.get_workflow_id(), "go", "release")
        DBOS.send(wfh2.get_workflow_id(), "go", "release")
        DBOS.send(wfh3.get_workflow_id(), "go", "release")
        DBOS.send(wfh4.get_workflow_id(), "go", "release")

        return (
            wfh1.get_result()
            + wfh2.get_result()
            + wfh3.get_result()
            + wfh4.get_result()
        )

    assert test_workflow("a", "b") == "adbdadbd"


def test_queue_step(dbos: DBOS) -> None:
    step_counter: int = 0
    wfid = str(uuid.uuid4())

    @DBOS.step()
    def test_step(var: str) -> str:
        assert DBOS.workflow_id == wfid
        nonlocal step_counter
        step_counter += 1
        return var + "1"

    DBOS.register_queue("test_queue")

    with SetWorkflowID(wfid):
        handle = DBOS.enqueue_workflow("test_queue", test_step, "abc")
    assert handle.get_result() == "abc1"
    with SetWorkflowID(wfid):
        handle = DBOS.enqueue_workflow("test_queue", test_step, "abc")
    assert handle.get_result() == "abc1"
    assert step_counter == 1


def test_limiter(dbos: DBOS, client: DBOSClient) -> None:

    @DBOS.workflow()
    def test_workflow(var1: str, var2: str) -> None:
        assert var1 == "abc" and var2 == "123"

    limit = 5
    period = 1.8
    period_ms = int(period * 1000)
    DBOS.register_queue("test_queue", limiter={"limit": limit, "period": period})

    handles: list[WorkflowHandle[None]] = []

    # Three times the limit, so three waves of `limit` a period apart. Enqueued in one
    # transaction, so no poll can catch the queue part-filled and split the first wave.
    num_waves = 3
    options: EnqueueOptions = {
        "queue_name": "test_queue",
        "workflow_name": test_workflow.__qualname__,
    }
    with client._sys_db.engine.begin() as conn:
        for _ in range(limit * num_waves):
            handles.append(client.enqueue_in_transaction(conn, options, "abc", "123"))
    for h in handles:
        h.get_result()

    # Time the limiter by dequeued_at, the database-side timestamp it actually
    # gates on. A wall clock read inside the workflow body would also measure how
    # long the executor took to pick the task up, which CI load stretches by
    # seconds, and how a wave splits across polls is not guaranteed either.
    dequeued_at: list[int] = []
    for h in handles:
        status = h.get_status()
        # Verify all workflows get the SUCCESS status eventually
        assert status.status == WorkflowStatusString.SUCCESS.value
        assert status.dequeued_at is not None
        dequeued_at.append(status.dequeued_at)
    dequeued_at.sort()

    # The limiter admits a workflow only when fewer than `limit` others were
    # dequeued in the preceding `period`. Both sides of that comparison come from
    # the same database clock, so the window holds exactly, give or take the
    # rounding into the millisecond column.
    for i in range(len(dequeued_at) - limit):
        assert dequeued_at[i + limit] - dequeued_at[i] >= period_ms - 10

    # ...and it spends that whole budget rather than trickling.
    assert sum(1 for t in dequeued_at if t < dequeued_at[0] + period_ms) == limit

    # And it does not stall. Deliberately loose: a wave goes out on the first poll
    # after its window opens, and how the polls line up is a CI-load lottery. The
    # window above is what pins the limiter down.
    spread = dequeued_at[-1] - dequeued_at[0]
    assert spread < num_waves * (period_ms + 2000)

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


def test_limiter_dequeue_blocks_on_peer_claim(
    dbos: DBOS, skip_with_sqlite: None
) -> None:
    """A peer mid-claim must block a rate-limited dequeue, not be skipped past.

    Under skip_locked the two dequeuers claim disjoint rows, each against its own
    pre-claim snapshot of the limiter budget, so each spends it in full.
    """

    @DBOS.workflow()
    def noop() -> str:
        return "done"

    limit = 2
    # A version this executor never runs, so the live queue worker leaves these rows alone.
    parked_version = "parked-version"
    queue = DBOS.register_queue(
        "limiter_lock_queue",
        limiter={"limit": limit, "period": 60},
    )
    # Distinct priorities so the head of the queue is deterministic.
    ids = []
    for priority in range(1, limit * 2 + 1):
        with SetEnqueueOptions(priority=priority, app_version=parked_version):
            ids.append(DBOS.enqueue_workflow(queue.name, noop).workflow_id)

    ws = SystemSchema.workflow_status
    head = (
        sa.select(ws.c.workflow_uuid)
        .where(ws.c.queue_name == queue.name)
        .where(ws.c.status == WorkflowStatusString.ENQUEUED.value)
        .order_by(ws.c.priority.asc(), ws.c.created_at.asc())
        .limit(limit)
        .with_for_update()
    )
    with dbos._sys_db.engine.begin() as peer:
        # A peer dequeuer holding an open claim on the whole limiter budget.
        assert [row[0] for row in peer.execute(head)] == ids[:limit]
        with pytest.raises(DBAPIError) as exc_info:
            dbos._sys_db.start_queued_workflows(
                queue, "test-executor", parked_version, None
            )
    assert dbos._sys_db.is_lock_conflict(exc_info.value)

    # Nothing was admitted behind the peer's back.
    for id in ids:
        status = dbos._sys_db.get_workflow_status(id)
        assert status is not None
        assert status["status"] == WorkflowStatusString.ENQUEUED.value


# Claimers whose heads differ lock disjoint rows, so only the claim lock keeps them from both spending one budget.
@pytest.mark.parametrize(
    "limits, partition, split_versions",
    [
        ({"global_concurrency": 1}, None, False),
        ({"global_concurrency": 1}, None, True),
        (
            {
                "partition_concurrency": 1,
                "partition_limiter": {"limit": 100, "period": 60},
            },
            "p",
            False,
        ),
    ],
    ids=["higher-priority", "other-version", "partition-higher-priority"],
)
def test_claim_lock_blocks_claimer_missing_new_head(
    dbos: DBOS,
    limits: Dict[str, Any],
    partition: Optional[str],
    split_versions: bool,
    skip_with_sqlite: None,
) -> None:
    """A claimer that misses a new queue head does not overspend the budget."""

    @DBOS.workflow()
    def noop(value: str) -> None:
        pass

    queue_name = f"unpolled-claim-lock-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, **limits)
    version_b = "parked-version"
    version_a = f"{version_b}-other" if split_versions else version_b

    def enqueue(priority: int, app_version: str) -> str:
        return _enqueue_row(
            noop,
            queue_name,
            partition=partition,
            priority=priority,
            app_version=app_version,
        )

    head_b = enqueue(5, version_b)

    # Pause claimer B after it has locked its head, before it marks it PENDING; other queues' polls pass through.
    paused = threading.Event()
    release = threading.Event()

    def pause_claimer_b() -> None:
        if threading.current_thread().name.startswith("claimer-b"):
            paused.set()
            release.wait(timeout=20)

    DebugTriggers.set_debug_trigger(
        DebugTriggers.DEBUG_TRIGGER_FIND_AND_MARK_AFTER_SELECT,
        DebugAction(callback=pause_claimer_b),
    )
    try:
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="claimer-b") as pool:
            claim_b = pool.submit(
                dbos._sys_db.start_queued_workflows,
                queue,
                "executor-b",
                version_b,
                partition,
            )
            assert paused.wait(timeout=5)

            # A head the paused claimer cannot see: it outranks the locked one, or only the other version claims it.
            head_a = enqueue(1, version_a)
            claim_a = dbos._sys_db.start_queued_workflows(
                queue, "executor-a", version_a, partition
            )
            release.set()
            assert claim_b.result() == ([head_b], None)
    finally:
        release.set()
        DebugTriggers.clear_debug_triggers()

    assert claim_a == ([], "claim_lock")
    status_a = dbos._sys_db.get_workflow_status(head_a)
    assert status_a is not None
    assert status_a["status"] == WorkflowStatusString.ENQUEUED.value
    assert _pending_by_partition(dbos, queue_name) == {partition: 1}


def test_sqlite_global_concurrency_claim_serializes_with_budget_read(
    dbos: DBOS,
) -> None:
    """#940 regression: on a SQLite system database, two claimers must not both
    read the global-concurrency budget before either takes the write lock.

    pysqlite's legacy transaction control only opens a transaction before the
    first INSERT/UPDATE/DELETE/REPLACE, so a plain SELECT runs in autocommit.
    Before the fix, start_queued_workflows' budget-reading SELECT ran before any
    write lock was taken, so a second claimer's own budget read could run
    concurrently and see the same stale room, letting both claim against one
    shared slot. After the fix, the write lock is taken before that first read,
    so a second claimer's own read blocks (SQLite's busy_timeout, not an
    immediate error) until the first claimer's transaction ends.

    This is deterministic, not timing-dependent: claimer A is paused with a
    debug trigger right after its own budget read (so A's connection, win or
    lose this race, is a real variable for the assertion), and claimer B is run
    with a short, fixed wait. Before the fix, B's debug trigger fires almost
    immediately even though A is still paused. After the fix, B cannot even
    reach its own budget read until A's transaction ends - the trigger not
    firing within the wait window is exactly what the fix makes true.
    """
    if not using_sqlite():
        pytest.skip(
            "SQLite-specific: this checks the sqlite3 driver's lazy "
            "transaction-start behavior, which does not apply to Postgres"
        )

    @DBOS.workflow()
    def noop(value: str) -> None:
        pass

    queue_name = f"unpolled-sqlite-concurrency-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, global_concurrency=1)
    ids = [
        _enqueue_row(noop, queue_name, partition=None, priority=i) for i in range(1, 3)
    ]

    a_at_budget_read = threading.Event()
    release_a = threading.Event()

    def pause_a() -> None:
        if threading.current_thread().name.startswith("claimer-a"):
            a_at_budget_read.set()
            release_a.wait(timeout=20)

    DebugTriggers.set_debug_trigger(
        DebugTriggers.DEBUG_TRIGGER_QUEUE_CONCURRENCY_AFTER_BUDGET_READ,
        DebugAction(callback=pause_a),
    )
    try:
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="claimer-a") as pool:
            claim_a = pool.submit(
                dbos._sys_db.start_queued_workflows,
                queue,
                "executor-a",
                GlobalParams.app_version,
                None,
            )
            assert a_at_budget_read.wait(
                timeout=5
            ), "claimer A never reached its budget read"

            b_at_budget_read = threading.Event()

            def mark_b() -> None:
                if threading.current_thread().name.startswith("claimer-b"):
                    b_at_budget_read.set()

            DebugTriggers.set_debug_trigger(
                DebugTriggers.DEBUG_TRIGGER_QUEUE_CONCURRENCY_AFTER_BUDGET_READ,
                DebugAction(callback=mark_b),
            )
            with ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="claimer-b"
            ) as pool_b:
                claim_b = pool_b.submit(
                    dbos._sys_db.start_queued_workflows,
                    queue,
                    "executor-b",
                    GlobalParams.app_version,
                    None,
                )
                # The fix: B cannot reach its own budget read while A still
                # holds the write lock open, paused mid-claim.
                assert not b_at_budget_read.wait(timeout=1), (
                    "claimer B reached its budget read while claimer A's "
                    "transaction was still open - the write lock was not taken "
                    "before the read (#940)"
                )
                release_a.set()
                # A claims the only slot global_concurrency=1 allows. B, reading
                # the budget only after A's claim has committed (the fix), must
                # correctly see it already spent - this is the actual bug: before
                # the fix, B's stale read let it claim a second slot too.
                assert claim_a.result(timeout=10) == ([ids[0]], None)
                assert claim_b.result(timeout=10) == ([], "concurrency")
    finally:
        release_a.set()
        DebugTriggers.clear_debug_triggers()

    status_a = dbos._sys_db.get_workflow_status(ids[0])
    status_b = dbos._sys_db.get_workflow_status(ids[1])
    assert (
        status_a is not None
        and status_a["status"] == WorkflowStatusString.PENDING.value
    )
    assert (
        status_b is not None
        and status_b["status"] == WorkflowStatusString.ENQUEUED.value
    )


def test_multiple_queues(dbos: DBOS) -> None:

    wf_counter = 0
    flag = False
    workflow_event = threading.Event()
    main_thread_event = threading.Event()

    @DBOS.workflow()
    def workflow_one() -> None:
        nonlocal wf_counter
        wf_counter += 1
        main_thread_event.set()
        workflow_event.wait()

    @DBOS.workflow()
    def workflow_two() -> None:
        nonlocal flag
        flag = True

    DBOS.register_queue("test_concurrency_queue", concurrency=1)
    handle1 = DBOS.enqueue_workflow("test_concurrency_queue", workflow_one)
    assert handle1.get_status().queue_name == "test_concurrency_queue"
    handle2 = DBOS.enqueue_workflow("test_concurrency_queue", workflow_two)

    @DBOS.workflow()
    def limited_workflow(var1: str, var2: str) -> None:
        assert var1 == "abc" and var2 == "123"

    limit = 5
    period = 1.8
    period_ms = int(period * 1000)
    DBOS.register_queue("test_limit_queue", limiter={"limit": limit, "period": period})

    handles: list[WorkflowHandle[None]] = []

    # Launch a number of tasks equal to three times the limit.
    # This should lead to three "waves" of the limit tasks being
    # executed simultaneously, followed by a wait of the period,
    # followed by the next wave.
    num_waves = 3
    for _ in range(limit * num_waves):
        h = DBOS.enqueue_workflow("test_limit_queue", limited_workflow, "abc", "123")
        handles.append(h)
    for h in handles:
        h.get_result()

    # Time the limiter by dequeued_at, the database-side timestamp it actually gates
    # on, as test_limiter does: a wall clock read inside the workflow body also
    # measures executor pickup and how a wave splits across polls.
    dequeued_at: list[int] = []
    for h in handles:
        status = h.get_status()
        assert status.dequeued_at is not None
        dequeued_at.append(status.dequeued_at)
    dequeued_at.sort()

    for i in range(len(dequeued_at) - limit):
        assert dequeued_at[i + limit] - dequeued_at[i] >= period_ms - 10

    # ...and it spends that whole budget rather than trickling one workflow at a time.
    assert sum(1 for t in dequeued_at if t < dequeued_at[0] + period_ms) == limit

    # Verify all workflows get the SUCCESS status eventually
    for h in handles:
        assert h.get_status().status == WorkflowStatusString.SUCCESS.value

    # Verify that during all this time, the second task
    # was not launched on the concurrency-limited queue.
    # Then, finish the first task and verify the second
    # task runs on schedule.
    assert not flag
    workflow_event.set()
    assert handle1.get_result() == None
    assert handle2.get_result() == None
    assert flag
    assert wf_counter == 1

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


def test_queue_workflow_in_recovered_workflow(
    dbos: DBOS, sqlite_path: Path, skip_with_sharding: None
) -> None:
    # We don't want to be taking queued jobs while subprocess runs
    DBOS.destroy()

    # Set up environment variables to trigger the crash in subprocess
    env = os.environ.copy()
    env["DIE_ON_PURPOSE"] = "true"

    # Run the script as a subprocess to get a workflow stuck
    process = subprocess.run(
        ["python", "tests/queuedworkflow.py", str(sqlite_path)],
        cwd=os.getcwd(),
        env=env,
        capture_output=True,
        text=True,
    )
    # print ("Process Return: ")
    # print (process.stdout)
    # print (process.stderr)
    assert process.returncode != 0  # Crashed

    # Run script again without crash
    process = subprocess.run(
        ["python", "tests/queuedworkflow.py", str(sqlite_path)],
        cwd=os.getcwd(),
        env=os.environ,
        capture_output=True,
        text=True,
    )
    # print ("Process Return: ")
    # print (process.stdout)
    # print (process.stderr)
    assert process.returncode == 0  # Ran to completion

    # Launch DBOS to check answer
    dbos = DBOS(config=default_config(sqlite_path))
    DBOS.launch()
    wfh: WorkflowHandle[int] = DBOS.retrieve_workflow("testqueuedwfcrash")
    assert wfh.get_result() == 5
    assert wfh.get_status().status == "SUCCESS"
    assert queue_entries_are_cleaned_up(dbos)
    return


def test_one_at_a_time_with_worker_concurrency(dbos: DBOS) -> None:
    wf_counter = 0
    flag = False
    workflow_event = threading.Event()
    main_thread_event = threading.Event()

    @DBOS.workflow()
    def workflow_one() -> None:
        nonlocal wf_counter
        wf_counter += 1
        main_thread_event.set()  # Signal main thread we got running
        workflow_event.wait()  # Wait to complete

    @DBOS.workflow()
    def workflow_two() -> None:
        nonlocal flag
        flag = True

    DBOS.register_queue("test_queue", worker_concurrency=1)
    handle1 = DBOS.enqueue_workflow("test_queue", workflow_one)
    handle2 = DBOS.enqueue_workflow("test_queue", workflow_two)

    # Wait until the first task is dequeued
    main_thread_event.wait()
    # Let pass a few dequeuing intervals
    time.sleep(2)
    # 2nd task should not have been dequeued
    assert not flag
    # Unlock the first task
    workflow_event.set()
    # Both tasks should have completed
    assert handle1.get_result() == None
    assert handle2.get_result() == None
    assert flag
    assert wf_counter == 1, f"wf_counter={wf_counter}"
    assert queue_entries_are_cleaned_up(dbos)


@pytest.mark.parametrize("is_async", [False, True])
def test_worker_concurrency_counts_claims_not_yet_running(
    config: DBOSConfig,
    cleanup_test_databases: None,
    monkeypatch: pytest.MonkeyPatch,
    is_async: bool,
) -> None:
    """A claimed workflow holds its worker slot before a thread or the event loop gets
    to it, so later polls cannot claim past worker_concurrency."""
    DBOS.destroy(destroy_registry=True)
    config["max_executor_threads"] = 2
    dbos = DBOS(config=config)

    start, finish = threading.Event(), threading.Event()
    lock = threading.Lock()
    running, peak = 0, 0

    def enter() -> None:
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)

    def leave() -> None:
        nonlocal running
        with lock:
            running -= 1

    @DBOS.workflow()
    def blocker() -> None:
        start.wait()

    @DBOS.workflow()
    def sync_wf() -> None:
        enter()
        finish.wait()
        leave()

    @DBOS.workflow()
    async def async_wf() -> None:
        enter()
        while not finish.is_set():
            await asyncio.sleep(0.01)
        leave()

    real_execute = _core._execute_dequeued_async

    async def execute_late(*args: Any, **kwargs: Any) -> Any:
        while not start.is_set():
            await asyncio.sleep(0.01)
        return await real_execute(*args, **kwargs)

    monkeypatch.setattr(_core, "_execute_dequeued_async", execute_late)

    real_count = dbos._active_workflows_set.count_for_queue
    wait_for_polls = count_polls(dbos, monkeypatch, "limited")

    # The load a poll would read right after each registration.
    loads: List[int] = []
    real_add = dbos._active_workflows_set.add

    def recording_add(*args: Any, **kwargs: Any) -> Any:
        entry = real_add(*args, **kwargs)
        loads.append(real_count("limited"))
        return entry

    monkeypatch.setattr(dbos._active_workflows_set, "add", recording_add)

    def claimed() -> int:
        return len(
            DBOS.list_workflows(
                queue_name="limited", status=WorkflowStatusString.PENDING.value
            )
        )

    def one_claimed() -> None:
        assert claimed() >= 1

    def one_running() -> None:
        assert running >= 1

    try:
        DBOS.launch()
        DBOS.register_queue("limited", worker_concurrency=1, polling_interval_sec=0.01)
        # Occupy both pool threads, so a claimed sync workflow waits for one.
        for _ in range(2):
            DBOS.start_workflow(blocker)
        workflow = async_wf if is_async else sync_wf
        handles = [DBOS.enqueue_workflow("limited", workflow) for _ in range(5)]

        # The third read follows at least one whole poll made after the first claim.
        retry_until_success(one_claimed)
        wait_for_polls(3)
        assert claimed() == 1

        start.set()
        retry_until_success(one_running)
        wait_for_polls(3)
        assert claimed() == 1

        # Each slot is released in turn, so the queue drains one at a time.
        finish.set()
        for handle in handles:
            result_within_30s(handle)
        assert peak == 1
        assert max(loads) == 1
        assert queue_entries_are_cleaned_up(dbos)

        # A result can be read before its execution releases the slot.
        def drained() -> None:
            assert real_count("limited") == 0

        retry_until_success(drained, interval=0.05, max_attempts=200)
    finally:
        start.set()
        finish.set()
        DBOS.destroy(destroy_registry=True)


def test_failed_async_handoff_releases_worker_slot(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A claimed workflow the event loop never gets gives its slot back."""

    @DBOS.workflow()
    async def workflow() -> str:
        return "ran"

    event_loop = dbos._background_event_loop
    real_submit = event_loop.submit_coroutine
    refused = threading.Event()

    def refuse_once(coro: Any) -> Any:
        if coro.__name__ == "start_workflow_task" and not refused.is_set():
            coro.close()
            refused.set()
            raise RuntimeError("Event loop not started")
        return real_submit(coro)

    monkeypatch.setattr(event_loop, "submit_coroutine", refuse_once)

    DBOS.register_queue("one_slot", worker_concurrency=1, polling_interval_sec=0.05)
    stranded = DBOS.enqueue_workflow("one_slot", workflow)
    assert refused.wait(30)
    handle: WorkflowHandle[Any] = DBOS.enqueue_workflow("one_slot", workflow)
    assert result_within_30s(handle) == "ran"
    assert stranded.get_status().status == WorkflowStatusString.PENDING.value


def test_dispatch_after_destroy_closed_the_loop_closes_its_coroutine(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A default destroy() closes the event loop before it joins the queue workers, so
    the loop refuses a workflow dispatched in between. Its coroutine is closed, not
    leaked."""

    @DBOS.workflow()
    async def workflow() -> None:
        pass

    event_loop = dbos._background_event_loop
    real_stop, real_submit = event_loop.stop, event_loop.submit_coroutine
    dispatching, loop_closed, dispatched = (threading.Event() for _ in range(3))
    submitted: List[Any] = []

    # The worker has claimed the workflow and dispatches it only once the loop is closed.
    def held_dispatch(instance: DBOS, status: Any, owner_xid: str) -> Any:
        dispatching.set()
        assert loop_closed.wait(30)
        try:
            return _core.execute_dequeued_workflow(instance, status, owner_xid)
        finally:
            dispatched.set()

    def stop_then_release(*args: Any, **kwargs: Any) -> None:
        real_stop(*args, **kwargs)
        loop_closed.set()

    def record(coro: Any) -> Any:
        submitted.append(coro)
        return real_submit(coro)

    monkeypatch.setattr("dbos._queue.execute_dequeued_workflow", held_dispatch)
    monkeypatch.setattr(event_loop, "stop", stop_then_release)
    monkeypatch.setattr(event_loop, "submit_coroutine", record)

    DBOS.register_queue("late", polling_interval_sec=0.05)
    DBOS.enqueue_workflow("late", workflow)
    assert dispatching.wait(30)
    DBOS.destroy()
    assert dispatched.wait(30)
    assert [inspect.getcoroutinestate(coro) for coro in submitted] == [
        inspect.CORO_CLOSED
    ]


@pytest.mark.parametrize("runs_before_submit_fails", [False, True])
def test_failed_submit_keeps_worker_slot(
    config: DBOSConfig,
    cleanup_test_databases: None,
    monkeypatch: pytest.MonkeyPatch,
    runs_before_submit_fails: bool,
) -> None:
    """ThreadPoolExecutor.submit queues its item before starting a thread for it, so if
    no thread can start it raises, yet a live thread still runs the item. The workflow
    holds its slot throughout, whether it starts before or after submit raises."""
    DBOS.destroy(destroy_registry=True)
    config["max_executor_threads"] = 1
    dbos = DBOS(config=config)
    free_pool, started, finish = (threading.Event() for _ in range(3))
    lock = threading.Lock()
    running, peak = 0, 0

    @DBOS.workflow()
    def blocker() -> None:
        free_pool.wait()

    @DBOS.workflow()
    def queued() -> None:
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)
        started.set()
        finish.wait()
        with lock:
            running -= 1

    try:
        DBOS.launch()
        executor = dbos._executor
        real_submit = executor.submit
        failed = threading.Event()

        def no_new_thread() -> None:
            if runs_before_submit_fails:
                free_pool.set()
                assert started.wait(30)
            raise RuntimeError("can't start new thread")

        def submit(fn: Any, *args: Any, **kwargs: Any) -> Any:
            if fn is not _core._execute_dequeued_wthread or failed.is_set():
                return real_submit(fn, *args, **kwargs)
            with monkeypatch.context() as m:
                m.setattr(executor, "_adjust_thread_count", no_new_thread)
                try:
                    return real_submit(fn, *args, **kwargs)
                finally:
                    failed.set()

        # Occupy the only pool thread.
        DBOS.start_workflow(blocker)
        monkeypatch.setattr(executor, "submit", submit)
        wait_for_polls = count_polls(dbos, monkeypatch, "one_slot")
        DBOS.register_queue("one_slot", worker_concurrency=1, polling_interval_sec=0.01)
        first = DBOS.enqueue_workflow("one_slot", queued)
        second = DBOS.enqueue_workflow("one_slot", queued)
        assert failed.wait(30)

        # Polls made while the first is queued, then while it runs, leave the second alone.
        wait_for_polls(3)
        assert second.get_status().status == WorkflowStatusString.ENQUEUED.value
        free_pool.set()
        assert started.wait(30)
        wait_for_polls(3)
        assert second.get_status().status == WorkflowStatusString.ENQUEUED.value

        finish.set()
        result_within_30s(first)
        result_within_30s(second)
        assert peak == 1

        # A result can be read before its execution releases the slot.
        def drained() -> None:
            assert dbos._active_workflows_set.count_for_queue("one_slot") == 0

        retry_until_success(drained, interval=0.05, max_attempts=200)
    finally:
        free_pool.set()
        finish.set()
        DBOS.destroy(destroy_registry=True)


# Declare a workflow globally (we need it to be registered across process under a known name)
# Counting, not a flag: several dequeued workflows start at once, and an Event would
# collapse their starts into one, leaving the waiter below short.
start_counter = threading.Semaphore(0)
end_event = threading.Event()


@DBOS.workflow()
def worker_concurrency_test_workflow() -> None:
    start_counter.release()
    end_event.wait()


local_concurrency_limit: int = 5
global_concurrency_limit: int = local_concurrency_limit * 2


def run_dbos_test_in_process(
    i: int,
    start_signal: multiprocessing.synchronize.Event,
    end_signal: multiprocessing.synchronize.Event,
    sqlite_path: Path,
) -> None:
    config = default_config(sqlite_path)
    dbos_config: DBOSConfig = {
        "name": "test-app",
        "system_database_url": config["system_database_url"],
    }
    dbos = DBOS(config=dbos_config)
    DBOS.launch()

    # The queue is already registered in the database by the parent process;
    # the queue manager picks it up via list_queues.
    # Wait to dequeue as many tasks as we can locally
    for _ in range(0, local_concurrency_limit):
        start_counter.acquire()
    # Signal the parent process we've dequeued
    start_signal.set()
    # Wait for the parent process to signal we can move on
    end_signal.wait()
    # Complete the task. 1 set should unblock them all
    end_event.set()

    # Now whatever is in the queue should be cleared up fast (start/end events are already set)
    queue_entries_are_cleaned_up(dbos)


# Test global concurrency and worker utilization by carefully filling the queue up to 1) the local limit 2) the global limit
# For the global limit, we fill the queue in 2 steps, ensuring that the 2nd worker is able to cap its local utilization even
# after having dequeued some tasks already
def test_worker_concurrency_with_n_dbos_instances(
    dbos: DBOS, sqlite_path: Path, skip_with_sqlite: None, skip_with_sharding: None
) -> None:
    # Ensure children processes do not share global variables (including DBOS instance) with the parent
    multiprocessing.set_start_method("spawn")

    # Re-initialize so the parent opts out of dequeuing — only the children should
    # dequeue and run workflows.
    config = default_config(sqlite_path)
    DBOS.destroy()
    dbos = DBOS(config=config)
    DBOS.listen_queues([])
    DBOS.launch()

    DBOS.register_queue(
        "test_queue",
        worker_concurrency=local_concurrency_limit,
        concurrency=global_concurrency_limit,
    )

    # First, start local concurrency limit tasks
    handles = []
    for _ in range(0, local_concurrency_limit):
        handles.append(
            DBOS.enqueue_workflow("test_queue", worker_concurrency_test_workflow)
        )

    # Start 2 workers
    processes = []
    start_signals = []
    end_signals = []
    manager = multiprocessing.Manager()
    for i in range(0, 2):
        os.environ["DBOS__VMID"] = f"test-executor-{i}"
        os.environ["DBOS__APPVERSION"] = GlobalParams.app_version
        start_signal = manager.Event()
        start_signals.append(start_signal)
        end_signal = manager.Event()
        end_signals.append(end_signal)
        process = multiprocessing.Process(
            target=run_dbos_test_in_process,
            args=(i, start_signal, end_signal, sqlite_path),
        )
        process.start()
        processes.append(process)
    del os.environ["DBOS__VMID"]
    del os.environ["DBOS__APPVERSION"]

    # Check that a single worker was able to acquire all the tasks
    loop = True
    while loop:
        for signal in start_signals:
            signal.wait(timeout=1)
            if signal.is_set():
                loop = False
    executors = []
    for handle in handles:
        status = handle.get_status()
        assert status.status == WorkflowStatusString.PENDING.value
        executors.append(status.executor_id)
    assert len(set(executors)) == 1

    # Now enqueue less than the local concurrency limit. Check that the 2nd worker acquired them. We won't have a signal set from the worker so we need to sleep a little.
    handles = []
    for _ in range(0, local_concurrency_limit - 1):
        handles.append(
            DBOS.enqueue_workflow("test_queue", worker_concurrency_test_workflow)
        )
    time.sleep(2)
    executors = []
    for handle in handles:
        status = handle.get_status()
        assert status.status == WorkflowStatusString.PENDING.value
        executors.append(status.executor_id)
    assert len(set(executors)) == 1

    # Now, enqueue two more tasks. This means qlen > local concurrency limit * 2 and qlen > global concurrency limit
    # We should have 1 tasks PENDING and 1 ENQUEUED, thus meeting both local and global concurrency limits
    handles = []
    for _ in range(0, 2):
        handles.append(
            DBOS.enqueue_workflow("test_queue", worker_concurrency_test_workflow)
        )
    # we can check the signal because the 2nd executor will set it
    num_dequeued = 0
    while num_dequeued < 2:
        for signal in start_signals:
            signal.wait(timeout=1)
            if signal.is_set():
                num_dequeued += 1
    executors = []
    statuses = []
    for handle in handles:
        status = handle.get_status()
        statuses.append(status.status)
        executors.append(status.executor_id)
    assert set(statuses) == {
        WorkflowStatusString.PENDING.value,
        WorkflowStatusString.ENQUEUED.value,
    }
    assert len(set(executors)) == 2
    assert "local" in executors

    # Now check in the DB that global concurrency is met
    with dbos._sys_db.engine.begin() as conn:
        query = (
            sa.select(sa.func.count())
            .select_from(SystemSchema.workflow_status)
            .where(
                SystemSchema.workflow_status.c.status
                == WorkflowStatusString.PENDING.value
            )
        )
        row = conn.execute(query).fetchone()

        assert row is not None, "Query returned no results"
        count = row[0]
        assert (
            count == global_concurrency_limit
        ), f"Expected {global_concurrency_limit} workflows, found {count}"

    # Signal the workers they can move on
    for signal in end_signals:
        signal.set()

    for process in processes:
        process.join()

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


# Test error cases where we have duplicated workflows starting with the same workflow ID.
def test_duplicate_workflow_id(dbos: DBOS) -> None:
    wfid = str(uuid.uuid4())

    @DBOS.workflow()
    def test_workflow(var1: str) -> str:
        DBOS.sleep(1)
        return var1

    @DBOS.workflow()
    def test_dup_workflow() -> None:
        DBOS.sleep(0.1)
        return

    @DBOS.dbos_class()
    class TestDup:
        @classmethod
        @DBOS.workflow()
        def test_workflow(cls, var1: str) -> str:
            DBOS.sleep(0.1)
            return var1

    @DBOS.dbos_class()
    class TestDupInst(DBOSConfiguredInstance):
        def __init__(self, config_name: str):
            self.config_name = config_name
            super().__init__(config_name)

        @DBOS.workflow()
        def test_workflow(self, var1: str) -> str:
            DBOS.sleep(0.1)
            return self.config_name + ":" + var1

    with SetWorkflowID(wfid):
        origHandle = DBOS.start_workflow(test_workflow, "abc")
        # The second one will generate a warning message but no error.
        test_dup_workflow()

    # It's okay to call the same workflow with the same ID again.
    with SetWorkflowID(wfid):
        same_handle = DBOS.start_workflow(test_workflow, "abc")

    # Call with a different function name is not allowed.
    with SetWorkflowID(wfid):
        with pytest.raises(Exception) as exc_info:
            DBOS.start_workflow(test_dup_workflow)
        assert "Workflow already exists with a different function name" in str(
            exc_info.value
        )

    # Call the same function name in a different class is not allowed.
    with SetWorkflowID(wfid):
        with pytest.raises(Exception) as exc_info:
            DBOS.start_workflow(TestDup.test_workflow, "abc")
        assert "Workflow already exists with a different function name" in str(
            exc_info.value
        )
    # Normal invocation is fine.
    res = TestDup.test_workflow("abc")
    assert res == "abc"

    # Call the same function name from a different instance is not allowed.
    wfid2 = str(uuid.uuid4())
    inst = TestDupInst("myconfig")
    with SetWorkflowID(wfid2):
        # Normal invocation is fine.
        res = inst.test_workflow("abc")
        assert res == "myconfig:abc"

    inst2 = TestDupInst("myconfig2")
    with SetWorkflowID(wfid2):
        with pytest.raises(Exception) as exc_info:
            inst2.test_workflow("abc")
        assert "Workflow already exists with a different config name" in str(
            exc_info.value
        )

    # Call the same function in a different queue would generate a warning, but is allowed.
    DBOS.register_queue("test_queue")
    with SetWorkflowID(wfid):
        handle = DBOS.enqueue_workflow("test_queue", test_workflow, "abc")
    assert handle.get_result() == "abc"

    # Call with a different input still uses the recorded input.
    with SetWorkflowID(wfid):
        res = test_workflow("def")
        # We want to see the warning message, but the result is non-deterministic
        # TODO: in the future, we may want to always use the recorded inputs.
        assert res == "abc" or res == "def"

    assert origHandle.get_result() == "abc"
    assert same_handle.get_result() == "abc"


def test_queue_recovery(dbos: DBOS) -> None:
    step_counter: int = 0
    step_enqueued: int = 0
    queued_steps = 5

    wfid = str(uuid.uuid4())
    DBOS.register_queue("test_queue")

    @DBOS.workflow()
    def test_workflow() -> list[int]:
        nonlocal step_enqueued
        assert DBOS.workflow_id == wfid
        handles = []
        for i in range(queued_steps):
            step_enqueued += 1
            h = DBOS.enqueue_workflow("test_queue", test_step, i)
            handles.append(h)
        return [h.get_result() for h in handles]

    @DBOS.step()
    def test_step(i: int) -> int:
        nonlocal step_counter
        step_counter += 1
        return i

    # Start the workflow. Wait for all five steps to start. Verify that they started.
    with SetWorkflowID(wfid):
        original_handle = DBOS.start_workflow(test_workflow)
    original_handle.get_result()

    assert step_counter == 5

    # Recover the workflow, then resume it.
    for h in DBOS.list_workflows(workflow_id_prefix=wfid):
        set_workflow_status(dbos._sys_db, h.workflow_id, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    # There should be one handle for the workflow and another for each queued step.
    assert len(recovery_handles) == queued_steps + 1
    # Verify that both the recovered and original workflows complete correctly.
    for rh in recovery_handles:
        if rh.get_workflow_id() == wfid:
            assert rh.get_result() == [0, 1, 2, 3, 4]
    assert original_handle.get_result() == [0, 1, 2, 3, 4]
    # Each step should start twice, once originally and once in recovery.
    assert step_counter == 5
    assert step_enqueued == 10

    # Rerun the workflow. Because each step is complete, none should start again.
    with SetWorkflowID(wfid):
        assert test_workflow() == [0, 1, 2, 3, 4]
    assert step_counter == 5
    assert step_enqueued == 10

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


def test_queue_concurrency_under_recovery(dbos: DBOS) -> None:
    event = threading.Event()
    wf_events = [threading.Event() for _ in range(2)]
    counter = 0

    @DBOS.workflow()
    def blocked_workflow(i: int) -> None:
        wf_events[i].set()
        nonlocal counter
        counter += 1
        event.wait()

    @DBOS.workflow()
    def noop() -> None:
        pass

    DBOS.register_queue(
        "test_queue", worker_concurrency=2
    )  # covers global concurrency limit because we have a single process
    handle1 = DBOS.enqueue_workflow("test_queue", blocked_workflow, 0)
    handle2 = DBOS.enqueue_workflow("test_queue", blocked_workflow, 1)
    handle3 = DBOS.enqueue_workflow("test_queue", noop)

    # Wait for the two first workflows to be dequeued
    for e in wf_events:
        e.wait()
        e.clear()

    assert counter == 2
    assert handle1.get_status().status == WorkflowStatusString.PENDING.value
    assert handle2.get_status().status == WorkflowStatusString.PENDING.value
    assert handle3.get_status().status == WorkflowStatusString.ENQUEUED.value

    # Manually update the database to pretend the 3rd workflow is PENDING and comes from another executor
    with dbos._sys_db.engine.begin() as c:
        query = (
            sa.update(SystemSchema.workflow_status)
            .values(status=WorkflowStatusString.PENDING.value, executor_id="other")
            .where(
                SystemSchema.workflow_status.c.workflow_uuid
                == handle3.get_workflow_id()
            )
        )
        c.execute(query)

    # Trigger workflow recovery. The two first workflows should still be blocked but the 3rd one enqueued
    recovered_other_handles = DBOS._recover_pending_workflows(["other"])
    assert handle1.get_status().status == WorkflowStatusString.PENDING.value
    assert handle2.get_status().status == WorkflowStatusString.PENDING.value
    assert len(recovered_other_handles) == 1
    assert recovered_other_handles[0].get_workflow_id() == handle3.get_workflow_id()
    assert handle3.get_status().status == WorkflowStatusString.ENQUEUED.value

    # Trigger workflow recovery for "local". The two first workflows should be re-enqueued then dequeued again
    recovered_local_handles = DBOS._recover_pending_workflows(["local"])
    assert len(recovered_local_handles) == 2
    for h in recovered_local_handles:
        assert h.get_workflow_id() in [
            handle1.get_workflow_id(),
            handle2.get_workflow_id(),
        ]
    assert counter == 2  # These will not run, they are already running

    # Because tasks are re-enqueued in order, the 3rd task is head of line blocked
    assert handle3.get_status().status == WorkflowStatusString.ENQUEUED.value

    # Unblock the first two workflows
    event.set()

    # Verify all queue entries eventually get cleaned up.
    assert handle1.get_result() == None
    assert handle2.get_result() == None
    assert handle3.get_result() == None
    assert handle3.get_status().executor_id == "local"
    assert queue_entries_are_cleaned_up(dbos)


def test_cancelling_queued_workflows(
    dbos: DBOS, skip_with_sqlite_imprecise_time: None
) -> None:
    start_event = threading.Event()
    blocking_event = threading.Event()

    @DBOS.workflow()
    def stuck_workflow() -> None:
        start_event.set()
        # Bounded so a failing assertion below fails the test instead of hanging teardown.
        blocking_event.wait(timeout=30)

    @DBOS.workflow()
    def regular_workflow() -> None:
        return

    # Enqueue both the blocked workflow and a regular workflow on a queue with concurrency 1
    DBOS.register_queue("test_queue", concurrency=1)
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        blocked_handle = DBOS.enqueue_workflow("test_queue", stuck_workflow)
    regular_handle = DBOS.enqueue_workflow("test_queue", regular_workflow)

    # Verify that the blocked workflow starts and is PENDING while the regular workflow remains ENQUEUED.
    start_event.wait()
    blocked_status = blocked_handle.get_status()
    assert blocked_status.status == WorkflowStatusString.PENDING.value
    # The dequeue refreshes updated_at, and nothing else has written this row since it was enqueued.
    assert blocked_status.created_at and blocked_status.updated_at
    assert blocked_status.updated_at > blocked_status.created_at
    assert regular_handle.get_status().status == WorkflowStatusString.ENQUEUED.value

    # Cancel the blocked workflow. Verify this lets the regular workflow run.
    dbos.cancel_workflow(wfid)
    assert blocked_handle.get_status().status == WorkflowStatusString.CANCELLED.value
    assert regular_handle.get_result() == None

    # Unblock the cancelled workflow's body. Even though it now runs to
    # completion, CANCELLED is terminal: it must not overwrite CANCELLED with
    # SUCCESS, and awaiting its result must raise.
    blocking_event.set()
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        blocked_handle.get_result()
    assert blocked_handle.get_status().status == WorkflowStatusString.CANCELLED.value

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


@pytest.mark.parametrize("partitioned", [False, True])
def test_dequeue_saturates_overflowing_timeout(
    dbos: DBOS, partitioned: bool, skip_with_sharding: None
) -> None:
    """An overflowing timeout cannot abort the claim of otherwise runnable rows."""
    from dbos._core import prepare_enqueued_workflow

    @DBOS.workflow()
    def noop() -> None:
        pass

    maximum = 2**63 - 1
    queue_name = f"overflow-{uuid.uuid4()}"
    queue = unpolled_queue(
        queue_name, **({"partition_concurrency": 1} if partitioned else {})
    )
    ids = [f"{queue_name}-{index}" for index in range(4)]
    rows = []
    for index, timeout in enumerate([maximum - 1000, 5000, None, maximum]):
        row = prepare_enqueued_workflow(
            dbos,
            noop,
            (),
            {},
            queue_name=queue_name,
            workflow_id=ids[index],
            queue_partition_key=str(index) if partitioned else None,
        )
        row["workflow_timeout_ms"] = timeout
        if index == 3:
            row["workflow_deadline_epoch_ms"] = maximum - 10000
        rows.append(row)
    dbos._sys_db.init_workflows(rows)

    before_ms = int(time.time() * 1000)
    if partitioned:
        claimed = dbos._sys_db.start_queued_partitioned_workflows(
            queue, GlobalParams.executor_id, GlobalParams.app_version
        )
    else:
        claimed, _ = dbos._sys_db.start_queued_workflows(
            queue, GlobalParams.executor_id, GlobalParams.app_version, None
        )
    after_ms = int(time.time() * 1000)

    assert set(claimed) == set(ids)
    statuses = [dbos._sys_db.get_workflow_status(wfid) for wfid in ids]
    assert all(
        status is not None and status["status"] == "PENDING" for status in statuses
    )
    deadlines = [status["workflow_deadline_epoch_ms"] for status in statuses if status]
    assert deadlines[0] == maximum
    assert isinstance(deadlines[0], int)
    assert deadlines[1] is not None
    assert before_ms + 5000 <= deadlines[1] <= after_ms + 5000
    assert deadlines[2] is None
    assert deadlines[3] == maximum - 10000


@pytest.mark.parametrize("partitioned", [False, True])
def test_dequeue_timeout_starts_at_claim(
    dbos: DBOS,
    partitioned: bool,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sharding: None,
) -> None:
    """Time a dequeue spends before claiming a workflow does not count against its timeout."""

    @DBOS.workflow()
    def noop() -> None:
        pass

    queue_name = f"claim-time-{uuid.uuid4()}"
    queue = unpolled_queue(
        queue_name, **({"partition_concurrency": 1} if partitioned else {})
    )
    wfid = f"{queue_name}-wf"
    row = prepare_enqueued_workflow(
        dbos,
        noop,
        (),
        {},
        queue_name=queue_name,
        workflow_id=wfid,
        queue_partition_key="p" if partitioned else None,
    )
    row["workflow_timeout_ms"] = 5000
    dbos._sys_db.init_workflows([row])

    # A fake clock that jumps ten seconds between this thread's select and its claim.
    start = now = 4_000_000_000
    clock = {**vars(time), "time": lambda: now}
    monkeypatch.setattr("dbos._sys_db.time", types.SimpleNamespace(**clock))
    test_thread = threading.current_thread()

    def advance_clock() -> None:
        nonlocal now
        if threading.current_thread() is test_thread:
            now = start + 10

    DebugTriggers.set_debug_trigger(
        (
            DebugTriggers.DEBUG_TRIGGER_PARTITIONED_DEQUEUE_AFTER_CANDIDATES
            if partitioned
            else DebugTriggers.DEBUG_TRIGGER_FIND_AND_MARK_AFTER_SELECT
        ),
        DebugAction(callback=advance_clock),
    )
    try:
        if partitioned:
            claimed = dbos._sys_db.start_queued_partitioned_workflows(
                queue, GlobalParams.executor_id, GlobalParams.app_version
            )
        else:
            claimed, _ = dbos._sys_db.start_queued_workflows(
                queue, GlobalParams.executor_id, GlobalParams.app_version, None
            )
    finally:
        DebugTriggers.clear_debug_triggers()

    assert claimed == [wfid]
    status = dbos._sys_db.get_workflow_status(wfid)
    assert status is not None
    assert status["workflow_deadline_epoch_ms"] == (start + 10) * 1000 + 5000


def test_timeout_queue(dbos: DBOS) -> None:
    @DBOS.workflow()
    def blocking_workflow() -> None:
        assert get_workflow_start_options().workflow_timeout_ms is None
        assert assert_current_dbos_context().workflow_deadline_epoch_ms is not None
        while True:
            DBOS.sleep(0.1)

    @DBOS.workflow()
    def normal_workflow() -> None:
        assert get_workflow_start_options().workflow_timeout_ms is None
        assert assert_current_dbos_context().workflow_deadline_epoch_ms is not None
        return

    DBOS.register_queue("test_queue", concurrency=1, polling_interval_sec=0.1)

    # Enqueue a few blocked workflow
    num_workflows = 3
    handles: list[WorkflowHandle[None]] = []
    for _ in range(num_workflows):
        with SetWorkflowTimeout(0.1):
            handle = DBOS.enqueue_workflow("test_queue", blocking_workflow)
            handles.append(handle)

    # Also enqueue a normal workflow. Its timeout is generous so a slow CI
    # runner cannot push the instantly-returning workflow past its deadline.
    with SetWorkflowTimeout(5.0):
        normal_handle = DBOS.enqueue_workflow("test_queue", normal_workflow)

    # Verify the blocked workflows are cancelled
    for handle in handles:
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            handle.get_result()

    # Verify the normal workflow succeeds
    normal_handle.get_result()

    # Verify if a parent called with a timeout enqueues a blocked child
    # the deadline propagates and the child is also cancelled.
    child_id = str(uuid.uuid4())
    DBOS.register_queue("regular_queue", polling_interval_sec=0.1)

    @DBOS.workflow()
    def parent_workflow() -> None:
        with SetWorkflowID(child_id):
            handle = DBOS.enqueue_workflow("regular_queue", blocking_workflow)
        handle.get_result()

    with SetWorkflowTimeout(1.0):
        handle = DBOS.enqueue_workflow("regular_queue", parent_workflow)
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        handle.get_result()

    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        DBOS.retrieve_workflow(child_id).get_result()

    # Verify if a parent called with a timeout enqueues a blocked child
    # then exits the deadline propagates and the child is cancelled.

    @DBOS.workflow()
    def exiting_parent_workflow() -> str:
        handle = DBOS.enqueue_workflow("regular_queue", blocking_workflow)
        return handle.get_workflow_id()

    with SetWorkflowTimeout(1.0):
        child_id = exiting_parent_workflow()
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        DBOS.retrieve_workflow(child_id).get_result()

    # Verify if a parent called with a timeout enqueues a child that
    # never starts because the queue is blocked, the deadline propagates
    # and both parent and child are cancelled.
    child_id = str(uuid.uuid4())
    DBOS.register_queue("stuck_queue", concurrency=1, polling_interval_sec=0.1)

    start_event = threading.Event()
    blocking_event = threading.Event()

    @DBOS.workflow()
    def stuck_workflow() -> None:
        start_event.set()
        blocking_event.wait()

    stuck_handle = DBOS.enqueue_workflow("stuck_queue", stuck_workflow)
    start_event.wait()

    @DBOS.workflow()
    def blocked_parent_workflow() -> None:
        with SetWorkflowID(child_id):
            DBOS.enqueue_workflow("stuck_queue", blocking_workflow)
        while True:
            DBOS.sleep(0.1)

    with SetWorkflowTimeout(1.0):
        handle = DBOS.start_workflow(blocked_parent_workflow)
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        handle.get_result()
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        DBOS.retrieve_workflow(child_id).get_result()
    blocking_event.set()
    stuck_handle.get_result()

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


@pytest.mark.asyncio
async def test_timeout_queue_async(dbos: DBOS, config: DBOSConfig) -> None:
    DBOS.destroy(destroy_registry=True)
    dbos = DBOS(config=config)
    DBOS.launch()

    @DBOS.workflow()
    async def blocking_workflow() -> None:
        assert get_workflow_start_options().workflow_timeout_ms is None
        assert assert_current_dbos_context().workflow_deadline_epoch_ms is not None
        while True:
            await DBOS.sleep_async(0.1)

    @DBOS.workflow()
    async def normal_workflow() -> None:
        assert get_workflow_start_options().workflow_timeout_ms is None
        assert assert_current_dbos_context().workflow_deadline_epoch_ms is not None
        return

    await DBOS.register_queue_async(
        "test_queue_async", concurrency=1, polling_interval_sec=0.1
    )

    # Enqueue a few blocked workflows
    num_workflows = 3
    handles: list[WorkflowHandleAsync[None]] = []
    for _ in range(num_workflows):
        with SetWorkflowTimeout(0.1):
            handle = await DBOS.enqueue_workflow_async(
                "test_queue_async", blocking_workflow
            )
            handles.append(handle)

    # Also enqueue a normal workflow. Its timeout is generous so a slow CI
    # runner cannot push the instantly-returning workflow past its deadline.
    with SetWorkflowTimeout(5.0):
        normal_handle = await DBOS.enqueue_workflow_async(
            "test_queue_async", normal_workflow
        )

    # Verify the blocked workflows are cancelled
    for handle in handles:
        with pytest.raises(DBOSAwaitedWorkflowCancelledError):
            await handle.get_result()

    # Verify the normal workflow succeeds
    await normal_handle.get_result()

    # Verify if a parent called with a timeout enqueues a blocked child
    # the deadline propagates and the child is also cancelled.
    child_id = str(uuid.uuid4())
    await DBOS.register_queue_async("regular_queue_async", polling_interval_sec=0.1)

    @DBOS.workflow()
    async def parent_workflow() -> None:
        with SetWorkflowID(child_id):
            handle = await DBOS.enqueue_workflow_async(
                "regular_queue_async", blocking_workflow
            )
        await handle.get_result()

    # Use a generous timeout: when the parent is enqueued (not started
    # directly), the deadline clock starts before the queue poller picks
    # it up. Under CI load, polling + scheduling jitter can consume most
    # of a 1s window and the parent's body would be cancelled before it
    # could enqueue the child row.
    with SetWorkflowTimeout(5.0):
        handle = await DBOS.enqueue_workflow_async(
            "regular_queue_async", parent_workflow
        )
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        await handle.get_result()

    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        await (await DBOS.retrieve_workflow_async(child_id)).get_result()

    # Verify if a parent called with a timeout enqueues a blocked child
    # then exits the deadline propagates and the child is cancelled.

    @DBOS.workflow()
    async def exiting_parent_workflow() -> str:
        handle = await DBOS.enqueue_workflow_async(
            "regular_queue_async", blocking_workflow
        )
        return handle.get_workflow_id()

    with SetWorkflowTimeout(1.0):
        child_id = await exiting_parent_workflow()
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        await (await DBOS.retrieve_workflow_async(child_id)).get_result()

    # Verify if a parent called with a timeout enqueues a child that
    # never starts because the queue is blocked, the deadline propagates
    # and both parent and child are cancelled.
    child_id = str(uuid.uuid4())
    await DBOS.register_queue_async(
        "stuck_queue_async", concurrency=1, polling_interval_sec=0.1
    )

    start_event = asyncio.Event()
    blocking_event = asyncio.Event()

    @DBOS.workflow()
    async def stuck_workflow() -> None:
        start_event.set()
        await blocking_event.wait()

    stuck_handle = await DBOS.enqueue_workflow_async(
        "stuck_queue_async", stuck_workflow
    )
    await start_event.wait()

    @DBOS.workflow()
    async def blocked_parent_workflow() -> None:
        with SetWorkflowID(child_id):
            await DBOS.enqueue_workflow_async("stuck_queue_async", blocking_workflow)
        while True:
            await DBOS.sleep_async(0.1)

    with SetWorkflowTimeout(1.0):
        handle = await DBOS.start_workflow_async(blocked_parent_workflow)
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        await handle.get_result()
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        await (await DBOS.retrieve_workflow_async(child_id)).get_result()
    blocking_event.set()
    await stuck_handle.get_result()

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


def test_resuming_queued_workflows(dbos: DBOS) -> None:
    start_event = threading.Event()
    blocking_event = threading.Event()

    @DBOS.workflow()
    def stuck_workflow() -> None:
        start_event.set()
        blocking_event.wait(timeout=30)

    @DBOS.workflow()
    def regular_workflow() -> None:
        return

    # Enqueue a blocked workflow and two regular workflows on a queue with concurrency 1
    DBOS.register_queue("test_queue", concurrency=1)
    wfid = str(uuid.uuid4())
    blocked_handle = DBOS.enqueue_workflow("test_queue", stuck_workflow)
    with SetWorkflowID(wfid):
        regular_handle_1 = DBOS.enqueue_workflow("test_queue", regular_workflow)
    regular_handle_2 = DBOS.enqueue_workflow("test_queue", regular_workflow)

    try:
        # Verify that the blocked workflow starts and is PENDING while the regular workflows remain ENQUEUED.
        assert start_event.wait(timeout=30)
        assert blocked_handle.get_status().status == WorkflowStatusString.PENDING.value
        assert (
            regular_handle_1.get_status().status == WorkflowStatusString.ENQUEUED.value
        )
        assert (
            regular_handle_2.get_status().status == WorkflowStatusString.ENQUEUED.value
        )

        # Resuming without a queue leaves the workflow waiting on its own queue.
        dbos.resume_workflow(wfid)
        status = regular_handle_1.get_status()
        assert status.status == WorkflowStatusString.ENQUEUED.value
        assert status.queue_name == "test_queue"

        # Resuming onto the internal queue starts it immediately, bypassing its queue.
        dbos.resume_workflow(wfid, queue_name=INTERNAL_QUEUE_NAME)
        assert regular_handle_1.get_result() == None
    finally:
        blocking_event.set()

    # The blocked workflow completes, and so does the second regular workflow.
    assert blocked_handle.get_result() == None
    assert regular_handle_2.get_result() == None

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


def test_resuming_queued_partitioned_workflows(
    dbos: DBOS, skip_with_sqlite_imprecise_time: None
) -> None:
    start_event = threading.Event()
    blocking_event = threading.Event()

    @DBOS.workflow()
    def stuck_workflow() -> None:
        start_event.set()
        blocking_event.wait(timeout=30)

    @DBOS.workflow()
    def regular_workflow() -> None:
        return

    # Enqueue a blocked workflow and two regular workflows on a queue with partition concurrency 1
    DBOS.register_queue("test_queue", partition_concurrency=1)
    wfid = str(uuid.uuid4())
    with SetEnqueueOptions(queue_partition_key="key"):
        blocked_handle = DBOS.enqueue_workflow("test_queue", stuck_workflow)
        with SetWorkflowID(wfid):
            regular_handle_1 = DBOS.enqueue_workflow("test_queue", regular_workflow)
        regular_handle_2 = DBOS.enqueue_workflow("test_queue", regular_workflow)

    try:
        # Verify that the blocked workflow starts and is PENDING while the regular workflows remain ENQUEUED.
        assert start_event.wait(timeout=30)
        assert blocked_handle.get_status().status == WorkflowStatusString.PENDING.value
        assert (
            regular_handle_1.get_status().status == WorkflowStatusString.ENQUEUED.value
        )
        assert (
            regular_handle_2.get_status().status == WorkflowStatusString.ENQUEUED.value
        )

        # Resuming without a queue leaves the workflow waiting on its own queue.
        dbos.resume_workflow(wfid)
        status = regular_handle_1.get_status()
        assert status.status == WorkflowStatusString.ENQUEUED.value
        assert status.queue_name == "test_queue"

        # Resuming onto the internal queue starts it immediately, bypassing its queue.
        dbos.resume_workflow(wfid, queue_name=INTERNAL_QUEUE_NAME)
        assert regular_handle_1.get_result() == None

        # A new partition key alone moves it out of the busy partition, still on its queue.
        dbos.resume_workflow(regular_handle_2.workflow_id, queue_partition_key="other")
        status = regular_handle_2.get_status()
        assert (status.queue_name, status.queue_partition_key) == (
            "test_queue",
            "other",
        )
        assert regular_handle_2.get_result() == None
        assert blocked_handle.get_status().status == WorkflowStatusString.PENDING.value
    finally:
        blocking_event.set()

    # The blocked workflow completes, and so does the second regular workflow.
    assert blocked_handle.get_result() == None
    assert regular_handle_2.get_result() == None

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


def test_dlq_enqueued_workflows(dbos: DBOS) -> None:
    start_event = threading.Event()
    blocking_event = threading.Event()
    max_recovery_attempts = 10
    recovery_count = 0

    @DBOS.workflow(max_recovery_attempts=max_recovery_attempts)
    def blocked_workflow() -> None:
        start_event.set()
        nonlocal recovery_count
        recovery_count += 1
        blocking_event.wait()

    @DBOS.workflow()
    def regular_workflow() -> None:
        return

    # Enqueue both the blocked workflow and a regular workflow on a queue with concurrency 1
    DBOS.register_queue("test_queue", concurrency=1)
    blocked_handle = DBOS.enqueue_workflow("test_queue", blocked_workflow)
    regular_handle = DBOS.enqueue_workflow("test_queue", regular_workflow)

    # Enqueue the blocked workflow repeatedly, verify recovery attempts is not increased
    for _ in range(max_recovery_attempts):
        with SetWorkflowID(blocked_handle.workflow_id):
            DBOS.enqueue_workflow("test_queue", blocked_workflow)
    recovery_attempts = blocked_handle.get_status().recovery_attempts
    assert recovery_attempts is not None and recovery_attempts <= 1

    # Verify that the blocked workflow starts and is PENDING while the regular workflow remains ENQUEUED.
    start_event.wait()
    assert blocked_handle.get_status().status == WorkflowStatusString.PENDING.value
    assert regular_handle.get_status().status == WorkflowStatusString.ENQUEUED.value
    blocking_event.set()
    assert blocked_handle.get_result() == None

    # Attempt to recover the blocked workflow the maximum number of times
    for i in range(max_recovery_attempts):
        start_event.clear()
        set_workflow_status(dbos._sys_db, blocked_handle.workflow_id, "PENDING")
        rh = DBOS._recover_pending_workflows()
        start_event.wait()
        assert recovery_count == i + 2
        recovery_attempts = blocked_handle.get_status().recovery_attempts
        assert recovery_attempts == i + 2
        rh[0].get_result()

    # Verify an additional recovery throws puts the workflow in the DLQ status.
    set_workflow_status(dbos._sys_db, blocked_handle.workflow_id, "PENDING")
    DBOS._recover_pending_workflows()

    # Recovery re-enqueues it, so the attempt counts once the queue thread claims it again.
    def dead_lettered() -> None:
        with dbos._sys_db.engine.begin() as c:
            query = sa.select(SystemSchema.workflow_status.c.recovery_attempts).where(
                SystemSchema.workflow_status.c.workflow_uuid
                == blocked_handle.get_workflow_id()
            )
            row = c.execute(query).fetchone()
        assert row is not None
        assert row[0] == max_recovery_attempts + 2
        assert (
            blocked_handle.get_status().status
            == WorkflowStatusString.MAX_RECOVERY_ATTEMPTS_EXCEEDED.value
        )

    retry_until_success(dead_lettered, interval=0.1, max_attempts=300)
    # Dead-lettering keeps the workflow's queue.
    assert blocked_handle.get_status().queue_name == "test_queue"

    # Verify the blocked workflow entering the DLQ lets the regular workflow run
    assert regular_handle.get_result() == None

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(dbos)


@pytest.mark.asyncio
async def test_simple_queue_async(dbos: DBOS) -> None:
    wf_counter: int = 0
    step_counter: int = 0

    wfid = str(uuid.uuid4())

    @DBOS.workflow()
    async def test_workflow(var1: str, var2: str) -> str:
        assert DBOS.workflow_id == wfid
        nonlocal wf_counter
        wf_counter += 1
        var1 = await test_step(var1)
        return var1 + var2

    @DBOS.step()
    async def test_step(var: str) -> str:
        nonlocal step_counter
        step_counter += 1
        return var + "d"

    await DBOS.register_queue_async("test_queue")

    with SetWorkflowID(wfid):
        handle = await DBOS.enqueue_workflow_async(
            "test_queue", test_workflow, "abc", "123"
        )
    assert (await handle.get_result()) == "abcd123"
    with SetWorkflowID(wfid):
        assert (await test_workflow("abc", "123")) == "abcd123"
    assert wf_counter == 1  # Direct re-invoke does not re-run the body (#762)
    assert step_counter == 1


def test_enqueue_options_require_a_queue(dbos: DBOS) -> None:
    # These options are interpreted by the queue machinery alone, so setting one
    # without a queue silently does nothing -- and persisting a dedup ID is unsafe,
    # because it becomes a unique-constraint violation once anything assigns the
    # row a queue name (e.g. recovery).

    @DBOS.workflow()
    def test_workflow(var: str) -> str:
        return var

    options: List[dict[str, Any]] = [
        {"deduplication_id": "dedup_without_queue"},
        {"priority": 5},
        {"queue_partition_key": "key_without_queue"},
        {"delay_seconds": 30},
    ]
    for option in options:
        wfid = str(uuid.uuid4())
        with pytest.raises(DBOSException) as exc_info:
            with SetEnqueueOptions(**option):
                with SetWorkflowID(wfid):
                    DBOS.start_workflow(test_workflow, "bob")
        message = str(exc_info.value)
        assert "not being enqueued" in message
        assert next(iter(option)) in message
        # The call must be rejected before any row is written, or it would leave
        # exactly the orphaned PENDING row this validation exists to prevent.
        assert DBOS.get_workflow_status(wfid) is None

    # app_version is excluded: without a queue it still decides which executors
    # can recover the workflow, so pinning it is meaningful and must keep working.
    pinned_id = str(uuid.uuid4())
    with SetEnqueueOptions(app_version="some_other_version"):
        with SetWorkflowID(pinned_id):
            DBOS.start_workflow(test_workflow, "bob")
    pinned = DBOS.get_workflow_status(pinned_id)
    assert pinned is not None and pinned.app_version == "some_other_version"


@pytest.mark.asyncio
async def test_enqueue_options_require_a_queue_async(dbos: DBOS) -> None:
    # start_workflow_async carries the same validation on a separate code path.

    @DBOS.workflow()
    async def test_workflow(var: str) -> str:
        return var

    wfid = str(uuid.uuid4())
    with pytest.raises(DBOSException) as exc_info:
        with SetEnqueueOptions(deduplication_id="dedup_without_queue"):
            with SetWorkflowID(wfid):
                await DBOS.start_workflow_async(test_workflow, "bob")
    assert "not being enqueued" in str(exc_info.value)
    assert await DBOS.get_workflow_status_async(wfid) is None


def test_queue_deduplication(dbos: DBOS, skip_with_sharding: None) -> None:
    queue_name = "test_dedup_queue"
    DBOS.register_queue(queue_name)
    workflow_event = threading.Event()

    @DBOS.workflow()
    def child_workflow(var1: str) -> str:
        workflow_event.wait()
        return var1 + "-c"

    @DBOS.workflow()
    def test_workflow(var1: str) -> str:
        # Make sure the child workflow is not blocked by the same deduplication ID
        child_handle = DBOS.enqueue_workflow(queue_name, child_workflow, var1)
        workflow_event.wait()
        return child_handle.get_result() + "-p"

    # Make sure only one workflow is running at a time
    wfid = str(uuid.uuid4())
    dedup_id = "my_dedup_id"
    with SetEnqueueOptions(deduplication_id=dedup_id):
        with SetWorkflowID(wfid):
            handle1 = DBOS.enqueue_workflow(queue_name, test_workflow, "abc")
    assert handle1.get_status().deduplication_id == dedup_id

    # Enqueue the same workflow with a different deduplication ID should be fine.
    with SetEnqueueOptions(deduplication_id="my_other_dedup_id"):
        another_handle = DBOS.enqueue_workflow(queue_name, test_workflow, "ghi")

    # Enqueue a workflow without deduplication ID should be fine.
    nodedup_handle1 = DBOS.enqueue_workflow(queue_name, test_workflow, "jkl")

    # Enqueued multiple times without deduplication ID but with different inputs should be fine, but get the result of the first one.
    with SetWorkflowID(wfid):
        nodedup_handle2 = DBOS.enqueue_workflow(queue_name, test_workflow, "mno")

    # Enqueue the same workflow with the same deduplication ID should raise an exception.
    wfid2 = str(uuid.uuid4())
    with SetEnqueueOptions(deduplication_id=dedup_id):
        with SetWorkflowID(wfid2):
            with pytest.raises(Exception) as exc_info:
                DBOS.enqueue_workflow(queue_name, test_workflow, "def")
        assert (
            f"Workflow {wfid2} was deduplicated due to an existing workflow in queue {queue_name} with deduplication ID {dedup_id}."
            in str(exc_info.value)
        )

    # Now unblock the first two workflows and wait for them to finish.
    workflow_event.set()
    assert handle1.get_result() == "abc-c-p"
    assert another_handle.get_result() == "ghi-c-p"
    assert nodedup_handle1.get_result() == "jkl-c-p"
    assert nodedup_handle2.get_result() == "abc-c-p"

    # Invoke the workflow again with the same deduplication ID now should be fine because it's no longer in the queue.
    with SetEnqueueOptions(deduplication_id=dedup_id):
        with SetWorkflowID(wfid2):
            handle2 = DBOS.enqueue_workflow(queue_name, test_workflow, "def")
    assert handle2.get_result() == "def-c-p"

    assert queue_entries_are_cleaned_up(dbos)


def test_queue_deduplication_recovery(dbos: DBOS, skip_with_sharding: None) -> None:
    queue_name = "test_dedup_queue"
    DBOS.register_queue(queue_name)
    workflow_event = threading.Event()
    dedup_id = "my_dedup_id"

    @DBOS.workflow()
    def child_workflow() -> None:
        workflow_event.wait()

    @DBOS.workflow()
    def test_workflow() -> str:
        with SetEnqueueOptions(deduplication_id=dedup_id):
            handle = DBOS.enqueue_workflow(queue_name, child_workflow)
            with pytest.raises(DBOSQueueDeduplicatedError):
                DBOS.enqueue_workflow(queue_name, child_workflow)
        return handle.workflow_id

    parent_id = str(uuid.uuid4())
    with SetWorkflowID(parent_id):
        child_id = test_workflow()
    handle: WorkflowHandle[str] = DBOS.retrieve_workflow(child_id)
    workflow_event.set()
    handle.get_result()

    steps = DBOS.list_workflow_steps(parent_id)
    assert len(steps) == 2
    assert steps[0]["child_workflow_id"] == child_id
    assert isinstance(steps[1]["error"], DBOSQueueDeduplicatedError)

    set_workflow_status(dbos._sys_db, parent_id, "PENDING")
    DBOS._recover_pending_workflows()
    assert DBOS.retrieve_workflow(parent_id).get_result() == child_id

    assert queue_entries_are_cleaned_up(dbos)


@pytest.mark.asyncio
async def test_queue_deduplication_async(dbos: DBOS, skip_with_sharding: None) -> None:
    queue_name = "test_dedup_queue_async"
    await DBOS.register_queue_async(queue_name)
    workflow_event = asyncio.Event()

    @DBOS.workflow()
    async def child_workflow(var1: str) -> str:
        await workflow_event.wait()
        return var1 + "-c"

    @DBOS.workflow()
    async def test_workflow(var1: str) -> str:
        # Make sure the child workflow is not blocked by the same deduplication ID
        child_handle = await DBOS.enqueue_workflow_async(
            queue_name, child_workflow, var1
        )
        await workflow_event.wait()
        return (await child_handle.get_result()) + "-p"

    # Make sure only one workflow is running at a time
    wfid = str(uuid.uuid4())
    dedup_id = "my_dedup_id"
    with SetEnqueueOptions(deduplication_id=dedup_id):
        with SetWorkflowID(wfid):
            handle1 = await DBOS.enqueue_workflow_async(
                queue_name, test_workflow, "abc"
            )

    # Enqueue the same workflow with a different deduplication ID should be fine.
    with SetEnqueueOptions(deduplication_id="my_other_dedup_id"):
        another_handle = await DBOS.enqueue_workflow_async(
            queue_name, test_workflow, "ghi"
        )

    # Enqueue a workflow without deduplication ID should be fine.
    nodedup_handle1 = await DBOS.enqueue_workflow_async(
        queue_name, test_workflow, "jkl"
    )

    # Enqueued multiple times without deduplication ID but with different inputs should be fine, but get the result of the first one.
    with SetWorkflowID(wfid):
        nodedup_handle2 = await DBOS.enqueue_workflow_async(
            queue_name, test_workflow, "mno"
        )

    # Enqueue the same workflow with the same deduplication ID should raise an exception.
    wfid2 = str(uuid.uuid4())
    with SetEnqueueOptions(deduplication_id=dedup_id):
        with SetWorkflowID(wfid2):
            with pytest.raises(Exception) as exc_info:
                await DBOS.enqueue_workflow_async(queue_name, test_workflow, "def")
        assert (
            f"Workflow {wfid2} was deduplicated due to an existing workflow in queue {queue_name} with deduplication ID {dedup_id}."
            in str(exc_info.value)
        )

    # Now unblock the first two workflows and wait for them to finish.
    workflow_event.set()
    assert (await handle1.get_result()) == "abc-c-p"
    assert (await another_handle.get_result()) == "ghi-c-p"
    assert (await nodedup_handle1.get_result()) == "jkl-c-p"
    assert (await nodedup_handle2.get_result()) == "abc-c-p"

    # Invoke the workflow again with the same deduplication ID now should be fine because it's no longer in the queue.
    with SetEnqueueOptions(deduplication_id=dedup_id):
        with SetWorkflowID(wfid2):
            handle2 = await DBOS.enqueue_workflow_async(
                queue_name, test_workflow, "def"
            )
    assert (await handle2.get_result()) == "def-c-p"

    assert queue_entries_are_cleaned_up(dbos)


def test_priority_queue(dbos: DBOS) -> None:
    # Enqueue workflows with different priorities; every queue is a priority queue, so priority needs no opt-in.
    DBOS.register_queue("test_queue_priority", concurrency=1)
    DBOS.register_queue("test_queue_child")

    workflow_event = threading.Event()
    wf_priority_list = []

    @DBOS.workflow()
    def child_workflow(p: int) -> int:
        workflow_event.wait()
        return p

    @DBOS.workflow()
    def test_workflow(priority: int) -> int:
        wf_priority_list.append(priority)
        # Make sure the priority is not propagated
        assert get_workflow_start_options().priority == None
        child_handle = DBOS.enqueue_workflow(
            "test_queue_child", child_workflow, priority
        )
        workflow_event.wait()
        return child_handle.get_result() + priority

    # Enqueue an invalid priority
    with pytest.raises(Exception) as exc_info:
        with SetEnqueueOptions(priority=-100):
            DBOS.enqueue_workflow("test_queue_priority", test_workflow, -100)
    assert "Invalid priority" in str(exc_info.value)

    wf_handles: list[WorkflowHandle[int]] = []
    # First, enqueue a workflow without priority
    handle = DBOS.enqueue_workflow("test_queue_priority", test_workflow, 0)
    wf_handles.append(handle)

    # Then, enqueue a workflow with priority 1 to 5
    for i in range(1, 6):
        with SetEnqueueOptions(priority=i):
            handle = DBOS.enqueue_workflow("test_queue_priority", test_workflow, i)
            assert handle.get_status().priority == i
        wf_handles.append(handle)

    # Finally, enqueue two workflows without priority again
    wf_handles.append(DBOS.enqueue_workflow("test_queue_priority", test_workflow, 6))
    wf_handles.append(DBOS.enqueue_workflow("test_queue_priority", test_workflow, 7))

    # The finish sequence should be 0, 6, 7, 1, 2, 3, 4, 5
    workflow_event.set()
    for i in range(len(wf_handles)):
        res = wf_handles[i].get_result()
        assert res == i * 2

    assert wf_priority_list == [0, 6, 7, 1, 2, 3, 4, 5]
    assert queue_entries_are_cleaned_up(dbos)


@pytest.mark.asyncio
async def test_priority_queue_async(dbos: DBOS) -> None:
    # Make sure that we can enqueue workflows with different priorities correctly
    await DBOS.register_queue_async("test_queue_priority_async", concurrency=1)
    await DBOS.register_queue_async("test_queue_child_async")

    workflow_event = asyncio.Event()
    wf_priority_list = []

    @DBOS.workflow()
    async def child_workflow(p: int) -> int:
        await workflow_event.wait()
        return p

    @DBOS.workflow()
    async def test_workflow(priority: int) -> int:
        wf_priority_list.append(priority)
        # Make sure the priority is not propagated
        assert get_workflow_start_options().priority == None
        child_handle = await DBOS.enqueue_workflow_async(
            "test_queue_child_async", child_workflow, priority
        )
        await workflow_event.wait()
        return (await child_handle.get_result()) + priority

    # Enqueue an invalid priority
    with pytest.raises(Exception) as exc_info:
        with SetEnqueueOptions(priority=-100):
            await DBOS.enqueue_workflow_async(
                "test_queue_priority_async", test_workflow, -100
            )
    assert "Invalid priority" in str(exc_info.value)

    wf_handles: List[WorkflowHandleAsync[int]] = []
    # First, enqueue a workflow without priority
    handle = await DBOS.enqueue_workflow_async(
        "test_queue_priority_async", test_workflow, 0
    )
    wf_handles.append(handle)

    # Then, enqueue a workflow with priority 1 to 5
    for i in range(1, 6):
        with SetEnqueueOptions(priority=i):
            handle = await DBOS.enqueue_workflow_async(
                "test_queue_priority_async", test_workflow, i
            )
        wf_handles.append(handle)

    # Finally, enqueue two workflows without priority again
    wf_handles.append(
        await DBOS.enqueue_workflow_async("test_queue_priority_async", test_workflow, 6)
    )
    wf_handles.append(
        await DBOS.enqueue_workflow_async("test_queue_priority_async", test_workflow, 7)
    )

    # The finish sequence should be 0, 6, 7, 1, 2, 3, 4, 5
    workflow_event.set()
    for i in range(len(wf_handles)):
        res = await wf_handles[i].get_result()
        assert res == i * 2

    assert wf_priority_list == [0, 6, 7, 1, 2, 3, 4, 5]
    assert queue_entries_are_cleaned_up(dbos)


def test_partitioned_queue_deduplication(
    dbos: DBOS, client: DBOSClient, skip_with_sharding: None
) -> None:
    # A deduplication ID spans every partition of its queue; per-partition dedup means prefixing the partition key.
    holder_started, holder_release = threading.Event(), threading.Event()
    reused_started, reused_release = threading.Event(), threading.Event()

    @DBOS.workflow()
    def holder_workflow() -> Optional[str]:
        holder_started.set()
        holder_release.wait()
        return DBOS.workflow_id

    @DBOS.workflow()
    def reused_workflow() -> Optional[str]:
        reused_started.set()
        reused_release.wait()
        return DBOS.workflow_id

    @DBOS.workflow()
    def normal_workflow() -> Optional[str]:
        return DBOS.workflow_id

    queue = DBOS.register_queue(
        f"partition_dedup_{uuid.uuid4()}", partition_concurrency=1
    )
    dedup_id = "partition-dedup-key"

    # The holder of the key starts on partition A and blocks there.
    with SetEnqueueOptions(queue_partition_key="dedup-a", deduplication_id=dedup_id):
        holder = queue.enqueue(holder_workflow)
    assert holder_started.wait(10)
    status = holder.get_status()
    assert status.status == WorkflowStatusString.PENDING.value
    assert (status.queue_partition_key, status.deduplication_id) == (
        "dedup-a",
        dedup_id,
    )

    # The same key on a different partition collides, through every enqueue path.
    with pytest.raises(DBOSQueueDeduplicatedError):
        with SetEnqueueOptions(
            queue_partition_key="dedup-b", deduplication_id=dedup_id
        ):
            queue.enqueue(normal_workflow)
    options: EnqueueOptions = {
        "queue_name": queue.name,
        "workflow_name": normal_workflow.__qualname__,
        "queue_partition_key": "dedup-b",
        "deduplication_id": dedup_id,
    }
    with pytest.raises(DBOSQueueDeduplicatedError):
        DBOS.enqueue_workflow_with_options(options)
    with pytest.raises(DBOSQueueDeduplicatedError):
        client.enqueue(options)

    # Under 'return-existing', a caller on partition B is handed the partition-A holder.
    with SetEnqueueOptions(
        queue_partition_key="dedup-b",
        deduplication_id=dedup_id,
        duplication_policy="return-existing",
    ):
        existing = queue.enqueue(normal_workflow)
    assert existing.workflow_id == holder.workflow_id
    assert existing.get_status().queue_partition_key == "dedup-a"

    # A different key on partition B is unaffected by the held key and runs to completion.
    with SetEnqueueOptions(
        queue_partition_key="dedup-b", deduplication_id=f"{dedup_id}-other"
    ):
        other = queue.enqueue(normal_workflow)
    assert other.get_result() == other.workflow_id

    # Once the holder reaches a terminal state, the key is released for any partition.
    holder_release.set()
    assert holder.get_result() == holder.workflow_id
    with SetEnqueueOptions(queue_partition_key="dedup-b", deduplication_id=dedup_id):
        reused = queue.enqueue(reused_workflow)
    assert reused_started.wait(10)
    assert reused.workflow_id != holder.workflow_id
    status = reused.get_status()
    assert (status.queue_partition_key, status.deduplication_id) == (
        "dedup-b",
        dedup_id,
    )
    reused_release.set()
    assert reused.get_result() == reused.workflow_id


def test_worker_concurrency_across_versions(dbos: DBOS, client: DBOSClient) -> None:
    DBOS.register_queue("test_worker_concurrency_across_versions", worker_concurrency=1)

    @DBOS.workflow()
    def test_workflow() -> str:
        workflow_id = DBOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    # First enqueue a workflow on the other version, then on the current version
    other_version = "other_version"
    other_version_handle: WorkflowHandle[None] = client.enqueue(
        {
            "queue_name": "test_worker_concurrency_across_versions",
            "workflow_name": test_workflow.__qualname__,
            "app_version": other_version,
        }
    )
    handle = DBOS.enqueue_workflow(
        "test_worker_concurrency_across_versions", test_workflow
    )

    # Verify the workflow on the current version completes, but the other version is still ENQUEUED
    assert handle.get_result()
    assert other_version_handle.get_status().status == "ENQUEUED"

    # Change the version, verify the other version complets
    GlobalParams.app_version = other_version
    assert other_version_handle.get_result()


def test_timeout_queue_recovery(dbos: DBOS) -> None:
    DBOS.register_queue("test_queue")
    evt = threading.Event()

    @DBOS.workflow()
    def blocking_workflow() -> None:
        evt.set()
        while True:
            DBOS.sleep(0.1)

    timeout = 3.0
    enqueue_time = time.time()
    with SetWorkflowTimeout(timeout):
        original_handle = DBOS.enqueue_workflow("test_queue", blocking_workflow)

    # Verify the workflow's timeout is properly configured
    evt.wait()
    original_status = original_handle.get_status()
    assert original_status.workflow_timeout_ms == timeout * 1000
    assert (
        original_status.workflow_deadline_epoch_ms is not None
        and original_status.workflow_deadline_epoch_ms > enqueue_time * 1000
    )
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        original_handle.get_result()

    # Reset the workflow to PENDING so it can be recovered. (update_workflow_outcome
    # cannot be used here: it will not move a workflow out of the terminal
    # CANCELLED state.) Its deadline goes far enough ahead that the timeout sweep
    # cannot cancel the row before recovery claims it.
    recovery_deadline = int(time.time() * 1000) + 10000
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .values(
                {
                    "status": "PENDING",
                    "workflow_deadline_epoch_ms": recovery_deadline,
                }
            )
            .where(
                SystemSchema.workflow_status.c.workflow_uuid
                == original_handle.workflow_id
            )
        )
    # Recover the workflow. Verify its deadline remains the same
    handles = DBOS._recover_pending_workflows()
    assert len(handles) == 1
    recovered_handle = handles[0]
    recovered_status = recovered_handle.get_status()
    assert recovered_status.workflow_timeout_ms == timeout * 1000
    assert recovered_status.workflow_deadline_epoch_ms == recovery_deadline

    # Expire the deadline recovery preserved: the sweep cancels the recovered run.
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .values({"workflow_deadline_epoch_ms": int(time.time() * 1000)})
            .where(
                SystemSchema.workflow_status.c.workflow_uuid
                == original_handle.workflow_id
            )
        )
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        recovered_handle.get_result()


def test_unsetting_timeout(dbos: DBOS) -> None:

    DBOS.register_queue("test_queue")

    @DBOS.workflow()
    def child() -> str:
        for _ in range(5):
            DBOS.sleep(1)
        workflow_id = DBOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    @DBOS.workflow()
    def parent(child_one: str, child_two: str) -> None:
        with SetWorkflowID(child_two):
            with SetWorkflowTimeout(None):
                DBOS.enqueue_workflow("test_queue", child)

        with SetWorkflowID(child_one):
            DBOS.enqueue_workflow("test_queue", child)

    child_one, child_two = str(uuid.uuid4()), str(uuid.uuid4())
    with SetWorkflowTimeout(2.0):
        DBOS.enqueue_workflow("test_queue", parent, child_one, child_two).get_result()

    # Verify child one, which has a propagated timeout, is cancelled
    handle: WorkflowHandle[str] = DBOS.retrieve_workflow(child_one)
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        handle.get_result()

    # Verify child two, which doesn't have a timeout, succeeds
    handle = DBOS.retrieve_workflow(child_two)
    assert handle.get_result() == child_two


def test_queue_executor_id(dbos: DBOS) -> None:

    DBOS.register_queue("test-queue")

    @DBOS.workflow()
    def example_workflow() -> str:
        workflow_id = DBOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    # Set an executor ID
    original_executor_id = str(uuid.uuid4())
    GlobalParams.executor_id = original_executor_id

    # Enqueue the workflow, validate its executor ID
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.enqueue_workflow("test-queue", example_workflow)
    assert handle.get_result() == wfid
    assert handle.get_status().executor_id == original_executor_id

    # Set a new executor ID
    new_executor_id = str(uuid.uuid4())
    GlobalParams.executor_id = new_executor_id

    # Re-enqueue the workflow, verify its executor ID does not change.
    with SetWorkflowID(wfid):
        handle = DBOS.enqueue_workflow("test-queue", example_workflow)
        assert handle.get_result() == wfid
    assert handle.get_status().executor_id == original_executor_id


# Non-basic types must be declared in an importable scope (so not inside a function)
# to be serializable and deserializable
class InnerType(BaseModel):
    one: str
    two: int


class OuterType(BaseModel):
    inner: InnerType


def test_complex_type(dbos: DBOS) -> None:
    DBOS.register_queue("test_queue")

    @DBOS.workflow()
    def workflow(input: OuterType) -> OuterType:
        return input

    # Verify a workflow with non-basic inputs and outputs can be enqueued
    inner = InnerType(one="one", two=2)
    outer = OuterType(inner=inner)

    handle = DBOS.enqueue_workflow("test_queue", workflow, outer)
    result = handle.get_result()

    def check(result: Any) -> None:
        assert isinstance(result, OuterType)
        assert isinstance(result.inner, InnerType)
        assert result.inner.one == outer.inner.one
        assert result.inner.two == outer.inner.two

    check(result)

    # Verify a workflow with non-basic inputs and outputs can be recovered
    start_event = threading.Event()
    event = threading.Event()

    @DBOS.workflow()
    def blocked_workflow(input: OuterType) -> OuterType:
        start_event.set()
        event.wait()
        return input

    handle = DBOS.enqueue_workflow("test_queue", blocked_workflow, outer)

    start_event.wait()
    recovery_handle = DBOS._recover_pending_workflows()[0]
    event.set()
    check(handle.get_result())
    check(recovery_handle.get_result())


def test_enqueue_version(dbos: DBOS) -> None:

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    DBOS.register_queue("queue")
    input = 5

    # Enqueue the app on a different version, verify it has that version
    future_version = str(uuid.uuid4())
    with SetEnqueueOptions(app_version=future_version):
        handle = DBOS.enqueue_workflow("queue", workflow, input)
    assert handle.get_status().app_version == future_version

    # Change the global version, verify it works
    GlobalParams.app_version = future_version
    assert handle.get_result() == input


@pytest.mark.asyncio
async def test_enqueue_version_async(dbos: DBOS) -> None:

    @DBOS.workflow()
    async def workflow(x: int) -> int:
        return x

    await DBOS.register_queue_async("queue")
    input = 5

    # Enqueue the app on a different version, verify it has that version
    future_version = str(uuid.uuid4())
    with SetEnqueueOptions(app_version=future_version):
        handle = await DBOS.enqueue_workflow_async("queue", workflow, input)
    assert (await handle.get_status()).app_version == future_version

    # Change the global version, verify it works
    GlobalParams.app_version = future_version
    assert await handle.get_result() == input


def test_dequeue_no_version_requires_latest(dbos: DBOS, client: DBOSClient) -> None:
    # A worker dequeues version-less (application_version IS NULL) workflows only when running the latest registered version; own-version workflows are always dequeued.
    queue_name = f"test_dequeue_latest_{uuid.uuid4()}"
    DBOS.register_queue(queue_name)

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    current_version = GlobalParams.app_version

    # Register a newer application version so this worker is no longer the latest.
    newer_version = f"newer-{uuid.uuid4()}"
    dbos._sys_db.create_application_version(newer_version)
    dbos._sys_db.update_application_version_timestamp(
        newer_version, int(time.time() * 1000) + 1_000_000
    )

    # Enqueue a version-less workflow (client enqueue with no app_version).
    versionless_handle: WorkflowHandle[int] = client.enqueue(
        {
            "queue_name": queue_name,
            "workflow_name": workflow.__qualname__,
        },
        5,
    )

    # Enqueue a workflow tagged with this worker's current version.
    versioned_handle = DBOS.enqueue_workflow(queue_name, workflow, 7)

    # The version-tagged workflow is dequeued and completes.
    assert versioned_handle.get_result() == 7

    # The version-less workflow is NOT dequeued: this worker is not the latest.
    assert versionless_handle.get_status().status == WorkflowStatusString.ENQUEUED.value

    # Make this worker the latest version again; now the version-less workflow runs.
    dbos._sys_db.update_application_version_timestamp(
        current_version, int(time.time() * 1000) + 2_000_000
    )
    assert versionless_handle.get_result() == 5


def test_queue_partitions(dbos: DBOS, client: DBOSClient) -> None:

    blocking_event = threading.Event()
    waiting_event = threading.Event()

    @DBOS.workflow()
    def blocked_workflow() -> str:
        waiting_event.set()
        blocking_event.wait()
        assert DBOS.workflow_id
        return DBOS.workflow_id

    @DBOS.workflow()
    def normal_workflow() -> str:
        assert DBOS.workflow_id
        return DBOS.workflow_id

    DBOS.register_queue("queue", partition_worker_concurrency=1)

    blocked_partition_key = "blocked"
    normal_partition_key = "normal"

    # Enqueue a blocked workflow on the blocked partition and, once it holds the
    # partition's only slot, a normal workflow behind it. Verify the normal
    # workflow is stuck. Enqueued together, a created_at tie on a second-resolution
    # clock (SQLite below 3.12) would leave their claim order to chance.
    with SetEnqueueOptions(queue_partition_key=blocked_partition_key):
        blocked_blocked_handle = DBOS.enqueue_workflow("queue", blocked_workflow)
    waiting_event.wait()
    try:
        with SetEnqueueOptions(queue_partition_key=blocked_partition_key):
            blocked_normal_handle = DBOS.enqueue_workflow("queue", normal_workflow)
        assert (
            blocked_blocked_handle.get_status().status
            == WorkflowStatusString.PENDING.value
        )
        assert (
            blocked_normal_handle.get_status().status
            == WorkflowStatusString.ENQUEUED.value
        )
        assert (
            blocked_blocked_handle.get_status().queue_partition_key
            == blocked_normal_handle.get_status().queue_partition_key
            == blocked_partition_key
        )
        # Enqueue a normal workflow on the other partition and verify it runs normally
        with SetEnqueueOptions(queue_partition_key=normal_partition_key):
            normal_handle = DBOS.enqueue_workflow("queue", normal_workflow)

        assert normal_handle.get_result()
        # The queue has polled since; the normal workflow is still stuck behind the blocked one.
        assert (
            blocked_normal_handle.get_status().status
            == WorkflowStatusString.ENQUEUED.value
        )
    finally:
        # Unblock the blocked partition; a failed assertion must not hang shutdown on it.
        blocking_event.set()

    # Verify the blocked partition's workflows complete
    assert blocked_blocked_handle.get_result()
    assert blocked_normal_handle.get_result()

    # Confirm client enqueue works with partitions
    client_handle: WorkflowHandle[None] = client.enqueue(
        {
            "queue_name": "queue",
            "workflow_name": normal_workflow.__qualname__,
            "queue_partition_key": blocked_partition_key,
        }
    )
    assert client_handle.get_result()


def test_partitioned_queue_does_not_starve_partitions(dbos: DBOS) -> None:
    """A partition with a little work is not starved by partitions with a lot, even
    when the queue-wide limit is too small to serve every partition at once.

    Measured in units of work rather than time so the assertion does not depend on
    machine speed: the small partitions must be served while the busy ones still
    have a backlog. Serving partitions in a fixed order would drain the busy ones
    first, since they hold every slot and reclaim it the moment one frees up.
    """

    busy_backlog = 60
    # The busy partitions sort first, so a fixed order would always prefer them.
    busy_partitions = ["aaa-busy-1", "aaa-busy-2"]
    small_partitions = [f"zzz-small-{i}" for i in range(4)]

    lock = threading.Lock()
    completed: dict[str, int] = {p: 0 for p in busy_partitions + small_partitions}

    @DBOS.workflow()
    def quick_workflow(partition: str) -> str:
        with lock:
            completed[partition] += 1
        return partition

    # Enqueue before registering, so the first sweep sees every partition at once.
    # Registering first lets the worker drain the busy backlog while the small
    # partitions are still being enqueued, which eats into the margin asserted below.
    queue_name = f"starvation_{uuid.uuid4().hex[:8]}"
    for partition in busy_partitions:
        with SetEnqueueOptions(queue_partition_key=partition):
            for _ in range(busy_backlog):
                DBOS.enqueue_workflow(queue_name, quick_workflow, partition)
    for partition in small_partitions:
        with SetEnqueueOptions(queue_partition_key=partition):
            DBOS.enqueue_workflow(queue_name, quick_workflow, partition)

    DBOS.register_queue(
        queue_name,
        partition_concurrency=1,
        worker_concurrency=2,
        polling_interval_sec=0.1,
    )

    def every_small_partition_served() -> int:
        with lock:
            assert all(completed[p] > 0 for p in small_partitions)
            return sum(completed[p] for p in busy_partitions)

    busy_done = retry_until_success(
        every_small_partition_served, interval=0.2, max_attempts=100
    )
    # The busy partitions drain at roughly the queue-wide limit per poll, so serving
    # the small ones promptly leaves most of that backlog outstanding. A fixed order
    # would leave none of it.
    assert busy_done < busy_backlog * len(busy_partitions) // 2


def test_partition_serialization_failure_skips_key(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A serialization failure on one partition key skips only that partition:
    the same sweep still dequeues other partitions, with no queue-wide backoff."""
    # partition_concurrency=2 keeps this queue on the per-partition sweep loop; only partition_concurrency=1 uses the batched path.
    queue = DBOS.register_queue(
        f"serialization_skip_{uuid.uuid4().hex[:8]}",
        partition_concurrency=2,
        polling_interval_sec=0.25,
    )
    # Sorts before the healthy key, so an escaping error would abort the sweep first.
    poisoned_key = "a_poisoned"
    healthy_key = "z_healthy"
    # The sweep shuffles partitions to prevent starvation, which would visit the healthy
    # key first half the time and let it drain even with the skip removed. Pin the order.
    monkeypatch.setattr(random, "shuffle", lambda seq: None)
    poison_active = threading.Event()
    poison_active.set()

    @DBOS.workflow()
    def wf() -> str:
        assert DBOS.workflow_id
        return DBOS.workflow_id

    real_start = dbos._sys_db.start_queued_workflows

    def poisoned_start(
        queue_arg: Queue,
        executor_id: str,
        app_version: str,
        queue_partition_key: Any = None,
        *args: Any,
        **kwargs: Any,
    ) -> Tuple[List[str], Optional[DequeueStopReason]]:
        if (
            poison_active.is_set()
            and queue_arg.name == queue.name
            and queue_partition_key == poisoned_key
        ):
            raise OperationalError("dequeue", None, driver_error("40001"))
        return real_start(
            queue_arg,
            executor_id,
            app_version,
            queue_partition_key,
            *args,
            **kwargs,
        )

    monkeypatch.setattr(dbos._sys_db, "start_queued_workflows", poisoned_start)

    with SetEnqueueOptions(queue_partition_key=poisoned_key):
        poisoned_handle = queue.enqueue(wf)
    with SetEnqueueOptions(queue_partition_key=healthy_key):
        healthy_handle = queue.enqueue(wf)

    # The healthy partition drains even though the poisoned one fails every sweep.
    # Bounded: without the per-partition skip the error aborts the sweep before the
    # healthy key is reached, and a bare get_result() would block forever instead of failing.
    def healthy_finished() -> None:
        assert healthy_handle.get_status().status == WorkflowStatusString.SUCCESS.value

    retry_until_success(healthy_finished, interval=0.1, max_attempts=100)
    assert healthy_handle.get_result()
    assert poisoned_handle.get_status().status == WorkflowStatusString.ENQUEUED.value

    # Once the contention clears, the poisoned partition drains on a later sweep.
    poison_active.clear()
    assert poisoned_handle.get_result()


def test_partition_sweep_stops_at_global_concurrency(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A partition sweep stops claiming once the queue-wide limit is spent, whether by its
    own claims or by peers after its snapshot, and the limit holds while partitions drain.
    """

    concurrency = 2
    partitions = 20
    lock = threading.Lock()
    running = 0
    peak = 0
    release = threading.Event()

    @DBOS.workflow()
    def blocking_wf(i: int) -> int:
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)
        release.wait()
        with lock:
            running -= 1
        return i

    queue = DBOS.register_queue(
        f"global_cap_sweep_{uuid.uuid4().hex[:8]}",
        concurrency=concurrency,
        partition_concurrency=1,
        polling_interval_sec=0.1,
    )

    # One entry per sweep of this queue: its budget, whether its snapshot was stale, and its claims.
    sweeps: List[Dict[str, Any]] = []
    spy_lock = threading.Lock()
    stale = False
    real_start = dbos._sys_db.start_queued_workflows
    real_pending = dbos._sys_db.count_pending_queue_workflows

    def spying_pending(queue_name: str) -> int:
        pending = real_pending(queue_name)
        if queue_name == queue.name:
            # A stale snapshot reports nothing running, as if taken before peers filled the limit.
            # Read once, so the test thread flipping it can't split the count from the record.
            is_stale = stale
            pending = 0 if is_stale else pending
            with spy_lock:
                sweeps.append(
                    {"budget": concurrency - pending, "stale": is_stale, "claims": []}
                )
        return pending

    def spying_start(
        queue_arg: Queue, *args: Any, **kwargs: Any
    ) -> Tuple[List[str], Optional[DequeueStopReason]]:
        result = real_start(queue_arg, *args, **kwargs)
        if queue_arg.name == queue.name:
            with spy_lock:
                sweeps[-1]["claims"].append((len(result[0]), result[1]))
        return result

    monkeypatch.setattr(dbos._sys_db, "count_pending_queue_workflows", spying_pending)
    monkeypatch.setattr(dbos._sys_db, "start_queued_workflows", spying_start)

    def running_is(n: int) -> Callable[[], None]:
        def check() -> None:
            with lock:
                assert running == n

        return check

    def completed_sweeps(is_stale: bool) -> List[Dict[str, Any]]:
        # The last sweep may still be claiming.
        with spy_lock:
            return [sweep for sweep in sweeps[:-1] if sweep["stale"] == is_stale]

    handles = []
    try:
        # Occupy one slot so a later sweep starts with a partly spent budget.
        with SetEnqueueOptions(queue_partition_key="busy"):
            handles.append(queue.enqueue(blocking_wf, -1))
        retry_until_success(running_is(1), interval=0.1, max_attempts=100)
        for i in range(partitions):
            with SetEnqueueOptions(queue_partition_key=f"p{i}"):
                handles.append(queue.enqueue(blocking_wf, i))
        retry_until_success(running_is(concurrency), interval=0.1, max_attempts=100)
        fresh_count = len(completed_sweeps(False))

        def swept_fresh() -> None:
            assert len(completed_sweeps(False)) >= fresh_count + 3

        retry_until_success(swept_fresh, interval=0.1, max_attempts=100)
        fresh = completed_sweeps(False)
        # No sweep attempts a claim once it has claimed its whole budget.
        for sweep in fresh:
            claimed = 0
            for count, _ in sweep["claims"]:
                assert claimed < sweep["budget"], sweep
                claimed += count
        assert any(s["budget"] == 1 and s["claims"] for s in fresh), fresh

        stale = True

        def swept_stale() -> None:
            assert len(completed_sweeps(True)) >= 3

        retry_until_success(swept_stale, interval=0.1, max_attempts=100)
        # A stale sweep stops at its first claim, which finds the queue-wide limit spent.
        for sweep in completed_sweeps(True):
            assert sweep["claims"] == [(0, "concurrency")], sweep
    finally:
        stale = False
        release.set()
    assert [handle.get_result() for handle in handles] == [-1] + list(range(partitions))
    assert peak == concurrency


def test_partition_sweep_stops_at_queue_claim_lock(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    """A peer holding a queue-wide claim lock stops a partition sweep at its first claim;
    a partition's own claim lock skips only that partition."""

    @DBOS.workflow()
    def wf(i: int) -> int:
        return i

    queue_wide = DBOS.register_queue(
        f"claim_lock_queue_{uuid.uuid4().hex[:8]}",
        concurrency=10,
        partition_concurrency=2,
        polling_interval_sec=0.1,
    )
    per_partition = DBOS.register_queue(
        f"claim_lock_partition_{uuid.uuid4().hex[:8]}",
        partition_concurrency=2,
        polling_interval_sec=0.1,
    )
    partitions = [f"p{i}" for i in range(5)]

    # One entry per sweep of queue_wide: each claim's (count, stop reason).
    sweeps: List[List[Tuple[int, Optional[DequeueStopReason]]]] = []
    spy_lock = threading.Lock()
    real_partitions = dbos._sys_db.get_queue_partitions
    real_start = dbos._sys_db.start_queued_workflows

    def spying_partitions(queue_name: str) -> List[str]:
        if queue_name == queue_wide.name:
            with spy_lock:
                sweeps.append([])
        return real_partitions(queue_name)

    def spying_start(
        queue_arg: Queue, *args: Any, **kwargs: Any
    ) -> Tuple[List[str], Optional[DequeueStopReason]]:
        result = real_start(queue_arg, *args, **kwargs)
        if queue_arg.name == queue_wide.name:
            with spy_lock:
                # A sweep begun before the spies were installed has no entry.
                if sweeps:
                    sweeps[-1].append((len(result[0]), result[1]))
        return result

    def completed_sweeps() -> List[List[Tuple[int, Optional[DequeueStopReason]]]]:
        # The last sweep may still be claiming.
        with spy_lock:
            return list(sweeps[:-1])

    with dbos._sys_db.engine.connect() as holder:
        with holder.begin():
            assert dbos._sys_db._claim_lock(holder, queue_wide.name, None)
            assert dbos._sys_db._claim_lock(holder, per_partition.name, "p0")
            wide_handles = []
            partition_handles = []
            for i, partition in enumerate(partitions):
                with SetEnqueueOptions(queue_partition_key=partition):
                    wide_handles.append(queue_wide.enqueue(wf, i))
                    partition_handles.append(per_partition.enqueue(wf, i))
            # Spy only once every partition is queued, so no sweep sees a partial or empty queue.
            monkeypatch.setattr(dbos._sys_db, "get_queue_partitions", spying_partitions)
            monkeypatch.setattr(dbos._sys_db, "start_queued_workflows", spying_start)

            def swept() -> None:
                assert len(completed_sweeps()) >= 3

            retry_until_success(swept, interval=0.1, max_attempts=100)
            # The queue-wide lock covers every partition, so each sweep stops at its first claim.
            for sweep in completed_sweeps():
                assert sweep == [(0, "claim_lock")], sweep

            # Only p0's lock is held, so the sweep passes it by and drains the rest.
            for handle in partition_handles[1:]:
                assert handle.get_result() is not None
            assert (
                partition_handles[0].get_status().status
                == WorkflowStatusString.ENQUEUED.value
            )
    # Releasing the locks lets both queues drain.
    assert [h.get_result() for h in wide_handles] == list(range(len(partitions)))
    assert partition_handles[0].get_result() == 0


@pytest.mark.asyncio
async def test_partition_worker_concurrency_async(dbos: DBOS) -> None:
    """partition_worker_concurrency is enforced *per partition*.

    Each partition independently runs up to partition_worker_concurrency async
    workflows concurrently on this worker; partitions neither share the limit nor
    block one another.
    """

    worker_concurrency = 2
    partitions = ["partition-a", "partition-b"]
    wfs_per_partition = 4

    unblock_event = threading.Event()
    # Async workflows run on the background event loop thread while these
    # assertions run on the test's loop, so guard the shared counters with a lock.
    lock = threading.Lock()
    running: dict[str, int] = {p: 0 for p in partitions}
    max_running: dict[str, int] = {p: 0 for p in partitions}

    @DBOS.workflow()
    async def blocking_workflow(partition: str) -> str:
        with lock:
            running[partition] += 1
            max_running[partition] = max(max_running[partition], running[partition])
        while not unblock_event.is_set():
            await asyncio.sleep(0.05)
        with lock:
            running[partition] -= 1
        assert DBOS.workflow_id is not None
        return DBOS.workflow_id

    await DBOS.register_queue_async(
        "queue", partition_worker_concurrency=worker_concurrency
    )

    # Enqueue more workflows per partition than the worker may run at once.
    handles: list[WorkflowHandleAsync[str]] = []
    for partition in partitions:
        with SetEnqueueOptions(queue_partition_key=partition):
            for _ in range(wfs_per_partition):
                handles.append(
                    await DBOS.enqueue_workflow_async(
                        "queue", blocking_workflow, partition
                    )
                )

    # Each partition should independently saturate its worker_concurrency limit.
    # If the limit were shared across partitions, they would compete and could
    # not all reach worker_concurrency at the same time.
    def all_partitions_saturated() -> None:
        with lock:
            for partition in partitions:
                assert running[partition] == worker_concurrency, (
                    f"partition {partition} has {running[partition]} running, "
                    f"expected {worker_concurrency}"
                )

    await retry_until_success_async(all_partitions_saturated)

    # Let several polling intervals pass and confirm no partition ever exceeded
    # its worker_concurrency limit.
    await asyncio.sleep(2)
    with lock:
        for partition in partitions:
            assert max_running[partition] == worker_concurrency

    # Unblock everything and confirm every workflow completes successfully.
    unblock_event.set()
    for handle in handles:
        assert await handle.get_result() is not None

    assert queue_entries_are_cleaned_up(dbos)


@pytest.mark.parametrize(
    "limits,per_partition,queue_wide",
    [
        # Per-partition concurrency with a queue-wide per-worker limit: the batched sweep.
        ({"partition_concurrency": 1, "worker_concurrency": 3}, 1, 3),
        # Per-partition concurrency above one, with a queue-wide global limit: the sweep loop.
        ({"partition_concurrency": 2, "global_concurrency": 3}, 2, 3),
        # Both limits on the per-worker axis at once.
        ({"partition_worker_concurrency": 2, "worker_concurrency": 3}, 2, 3),
    ],
    ids=["partition-and-worker", "partition-and-global", "partition-and-worker-axis"],
)
def test_partition_limits_bound_both_scopes(
    dbos: DBOS, limits: dict[str, Any], per_partition: int, queue_wide: int
) -> None:
    """A per-partition limit caps each partition while the queue-wide limit caps them
    together: the queue saturates at the queue-wide limit, no partition ever exceeds
    its own, and every workflow still completes."""

    partitions = [f"partition-{i}" for i in range(4)]
    unblock_event = threading.Event()
    lock = threading.Lock()
    running: dict[str, int] = {p: 0 for p in partitions}
    max_running: dict[str, int] = {p: 0 for p in partitions}
    total_running = 0
    max_total_running = 0

    @DBOS.workflow()
    def blocking_workflow(partition: str) -> str:
        nonlocal total_running, max_total_running
        with lock:
            running[partition] += 1
            total_running += 1
            max_running[partition] = max(max_running[partition], running[partition])
            max_total_running = max(max_total_running, total_running)
        unblock_event.wait()
        with lock:
            running[partition] -= 1
            total_running -= 1
        assert DBOS.workflow_id is not None
        return DBOS.workflow_id

    polling_interval = 0.5
    queue = DBOS.register_queue(
        f"partition_limits_{uuid.uuid4().hex[:8]}",
        polling_interval_sec=polling_interval,
        **limits,
    )

    handles: list[WorkflowHandle[str]] = []
    for partition in partitions:
        with SetEnqueueOptions(queue_partition_key=partition):
            for _ in range(3):
                handles.append(
                    DBOS.enqueue_workflow(queue.name, blocking_workflow, partition)
                )

    def queue_saturated() -> None:
        with lock:
            assert total_running == queue_wide

    try:
        retry_until_success(queue_saturated)

        # Let several polling intervals pass: neither limit is ever exceeded, and the partitions with no room stay blocked rather than borrowing another's.
        time.sleep(4 * polling_interval)
        with lock:
            assert max_total_running == queue_wide
            assert all(max_running[p] <= per_partition for p in partitions)
    finally:
        # Always release the blocked workflows: leaving them parked would stall shutdown.
        unblock_event.set()
    for handle in handles:
        assert handle.get_result() is not None

    with lock:
        assert max_total_running == queue_wide
        assert all(max_running[p] <= per_partition for p in partitions)
    assert queue_entries_are_cleaned_up(dbos)


@pytest.mark.parametrize(
    "limits",
    [
        {"global_concurrency": 1, "partition_concurrency": 1},
        {"limiter": {"limit": 1, "period": 60}, "partition_concurrency": 1},
    ],
    ids=["global-concurrency", "limiter"],
)
def test_queue_wide_limit_holds_across_executors(
    dbos: DBOS, limits: dict[str, Any], skip_with_sqlite: None
) -> None:
    """A queue-wide limit on a partitioned queue binds the whole queue, so two executors
    sweeping different partitions cannot each spend it."""

    @DBOS.workflow()
    def noop() -> str:
        return "done"

    # A version this executor never runs, so the live queue worker leaves these rows alone.
    parked_version = "parked-version"
    # Park the live worker as well: its own serializable sweeps read the same predicate
    # these threads write, so it can join their conflict graph and abort one of them.
    queue = DBOS.register_queue(
        f"cross_executor_{uuid.uuid4().hex[:8]}",
        polling_interval_sec=3600.0,
        **limits,
    )
    ws = SystemSchema.workflow_status

    def pending_count() -> int:
        with dbos._sys_db.engine.begin() as c:
            return (
                c.execute(
                    sa.select(sa.func.count())
                    .select_from(ws)
                    .where(ws.c.queue_name == queue.name)
                    .where(ws.c.status == WorkflowStatusString.PENDING.value)
                ).scalar()
                or 0
            )

    # Repeat: the two sweeps must interleave inside the window the guard protects, which
    # a single trial can miss.
    for trial in range(3):
        partitions = [f"a{trial}", f"b{trial}"]
        for partition in partitions:
            with SetEnqueueOptions(
                queue_partition_key=partition, app_version=parked_version
            ):
                DBOS.enqueue_workflow(queue.name, noop)

        barrier = threading.Barrier(len(partitions))
        claimed: List[List[str]] = [[] for _ in partitions]

        def sweep(index: int, partition: str) -> None:
            barrier.wait()
            try:
                claimed[index], _ = dbos._sys_db.start_queued_workflows(
                    queue, f"executor-{index}", parked_version, partition, 0, 0
                )
            except DBAPIError:
                # Losing the race is the correct outcome; admitting is not.
                pass

        # Losing the race admits nothing, but an attempt where neither admits anything
        # raced an already-spent budget rather than a free one, so it tested nothing.
        # Serializable isolation can abort both sweeps, so re-race until one wins. The
        # guard below is checked on every attempt regardless of who won.
        for _ in range(10):
            barrier = threading.Barrier(len(partitions))
            claimed = [[] for _ in partitions]
            threads = [
                threading.Thread(target=sweep, args=(i, p))
                for i, p in enumerate(partitions)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            assert pending_count() <= 1, (
                f"trial {trial}: two executors each spent the queue-wide budget, "
                f"claiming {claimed}"
            )
            if sum(len(c) for c in claimed) >= 1:
                break
        else:
            pytest.fail(
                f"trial {trial}: no sweep ever admitted a workflow, so every attempt "
                "raced an already-spent budget"
            )

        # Retire this trial's claim so the next starts from a free budget. A rate-limit
        # slot is retired by its window, not by status -- rate_limit_remaining counts any
        # non-ENQUEUED row inside the period -- so clear the flag too.
        with dbos._sys_db.engine.begin() as c:
            c.execute(
                sa.update(ws)
                .where(ws.c.workflow_uuid.in_([id for ids in claimed for id in ids]))
                .values(status=WorkflowStatusString.SUCCESS.value, rate_limited=False)
            )


def test_partition_limiter_with_queue_wide_limiter(dbos: DBOS) -> None:
    """Both rate limits bind at once: each partition spends its own window, and the
    queue-wide window caps the total across partitions."""

    @DBOS.workflow()
    def noop(tag: str) -> str:
        return tag

    queue_limit, partition_limit = 3, 1
    partitions = [f"p{i}" for i in range(4)]
    polling_interval = 0.25
    queue = DBOS.register_queue(
        "partition_and_queue_limiter",
        limiter={"limit": queue_limit, "period": 60},
        partition_limiter={"limit": partition_limit, "period": 60},
        polling_interval_sec=polling_interval,
    )

    ids = []
    for partition in partitions:
        with SetEnqueueOptions(queue_partition_key=partition):
            for _ in range(2):
                ids.append(
                    DBOS.enqueue_workflow(queue.name, noop, partition).workflow_id
                )

    def statuses() -> List[str]:
        return [dbos._sys_db.get_workflow_status(id)["status"] for id in ids]  # type: ignore

    # The queue-wide window caps the total at three, one from each of three partitions: the per-partition window admits only one apiece.
    def limiter_budget_spent() -> None:
        assert statuses().count(WorkflowStatusString.SUCCESS.value) == queue_limit

    retry_until_success(limiter_budget_spent)

    # Several polling intervals with no further admission: both windows stay spent.
    time.sleep(4 * polling_interval)
    final = statuses()
    assert final.count(WorkflowStatusString.SUCCESS.value) == queue_limit
    started_partitions = [
        dbos._sys_db.get_workflow_status(id)["queue_partition_key"]  # type: ignore
        for id, status in zip(ids, final)
        if status != WorkflowStatusString.ENQUEUED.value
    ]
    assert len(set(started_partitions)) == queue_limit


def _enqueue_partition_rows(
    dbos: DBOS,
    func: Any,
    queue_name: str,
    prefix: str,
    partitions: List[str],
    per_partition: int,
) -> dict[str, List[str]]:
    """Insert ENQUEUED rows for func across partitions of an unpolled queue.
    Returns each partition's workflow IDs in enqueue (created_at) order."""
    ids: dict[str, List[str]] = {p: [] for p in partitions}
    statuses = []
    for partition in partitions:
        for i in range(per_partition):
            wfid = f"{prefix}-{partition}-{i}"
            statuses.append(
                prepare_enqueued_workflow(
                    dbos,
                    func,
                    (wfid,),
                    {},
                    queue_name=queue_name,
                    workflow_id=wfid,
                    queue_partition_key=partition,
                )
            )
            ids[partition].append(wfid)
    inserted = dbos._sys_db.init_workflows(statuses)
    assert len(inserted) == len(partitions) * per_partition
    return ids


def _enqueue_row(
    func: Callable[[str], None],
    queue_name: str,
    *,
    partition: Optional[str],
    priority: int,
    app_version: Optional[str] = None,
) -> str:
    """Enqueue one workflow on an unpolled queue, returning its workflow ID."""
    with SetEnqueueOptions(
        priority=priority, app_version=app_version, queue_partition_key=partition
    ):
        return DBOS.enqueue_workflow(queue_name, func, "row").workflow_id


def _pending_by_partition(dbos: DBOS, queue_name: str) -> Dict[Optional[str], int]:
    ws = SystemSchema.workflow_status
    with dbos._sys_db.engine.begin() as c:
        rows = c.execute(
            sa.select(ws.c.queue_partition_key, sa.func.count())
            .where(ws.c.queue_name == queue_name)
            .where(ws.c.status == WorkflowStatusString.PENDING.value)
            .group_by(ws.c.queue_partition_key)
        ).fetchall()
    return {key: count for key, count in rows}


def test_partitioned_batch_dequeue_sweep_cap(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    """A sweep bounded only by PARTITIONED_DEQUEUE_SWEEP_CAP admits that many heads in
    partition order; admitted partitions are PENDING-gated, so the next sweep rotates
    onward to the remaining partitions."""

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-sweep-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    partitions = [f"p{i}" for i in range(8)]
    ids = _enqueue_partition_rows(dbos, batch_wf, queue_name, "sweep", partitions, 1)

    monkeypatch.setattr(type(dbos._sys_db), "PARTITIONED_DEQUEUE_SWEEP_CAP", 5)

    def start() -> List[str]:
        return dbos._sys_db.start_queued_partitioned_workflows(
            queue, GlobalParams.executor_id, GlobalParams.app_version
        )

    assert start() == [ids[p][0] for p in partitions[:5]]
    assert start() == [ids[p][0] for p in partitions[5:]]
    assert start() == []


def test_partitioned_batch_dequeue_exclusive_direct(
    dbos: DBOS, skip_with_sharding: None
) -> None:
    """With partition_concurrency=1, one batched call admits exactly each partition's
    head-of-line row; a partition admits nothing more until its head finishes."""

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-excl-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    partitions = ["p0", "p1", "p2"]
    ids = _enqueue_partition_rows(dbos, batch_wf, queue_name, "excl", partitions, 3)

    def start() -> List[str]:
        return dbos._sys_db.start_queued_partitioned_workflows(
            queue, GlobalParams.executor_id, GlobalParams.app_version
        )

    # Heads only, one per partition
    assert start() == [ids[p][0] for p in partitions]
    # Every partition has a PENDING head, so nothing else is admitted
    assert start() == []
    # Completing one partition's head opens that partition alone
    set_workflow_status(dbos._sys_db, ids["p1"][0], WorkflowStatusString.SUCCESS.value)
    assert start() == [ids["p1"][1]]


def test_partitioned_batch_dequeue_skips_requeued_rows(
    dbos: DBOS, skip_with_sqlite: None, skip_with_sharding: None
) -> None:
    """A candidate moved to another queue mid-sweep (e.g. by resume_workflows,
    which rewrites queue_name while leaving status ENQUEUED) must be dropped by
    the claim guard, not flipped and run under the wrong queue."""
    from sqlalchemy import event

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-requeue-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    ids = _enqueue_partition_rows(dbos, batch_wf, queue_name, "requeue", ["p0"], 3)
    head_id = ids["p0"][0]
    # Resume onto another unpolled queue: the internal queue is live, and its worker would drain the row before the assertions below.
    resume_target = f"unpolled-resume-{uuid.uuid4().hex[:8]}"

    # Fire between the candidate snapshot (starts WITH RECURSIVE) and the lock select, which is the sweep's only SELECT keyed on workflow_uuid.
    moved = threading.Event()
    # Only the sweep's own statements fire: background jobs share the engine.
    sweeper = threading.get_ident()

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        stmt = statement.lstrip().upper()
        if (
            threading.get_ident() == sweeper
            and not moved.is_set()
            and stmt.startswith("SELECT")
            and "WORKFLOW_UUID IN" in stmt
        ):
            moved.set()  # Set first: resume_workflows itself runs a SELECT ... IN
            dbos._sys_db.resume_workflows([head_id], queue_name=resume_target)

    event.listen(dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    try:
        ret = dbos._sys_db.start_queued_partitioned_workflows(
            queue, GlobalParams.executor_id, GlobalParams.app_version
        )
    finally:
        event.remove(
            dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    assert moved.is_set()
    # The moved head was the sole candidate and must not have been claimed
    assert ret == []
    status = dbos._sys_db.get_workflow_status(head_id)
    assert status is not None
    assert status["status"] == WorkflowStatusString.ENQUEUED.value
    assert status["queue_name"] == resume_target

    # The next sweep sees the remaining row as the partition's new head
    assert dbos._sys_db.start_queued_partitioned_workflows(
        queue, GlobalParams.executor_id, GlobalParams.app_version
    ) == [ids["p0"][1]]

    if not using_sqlite():
        return
    # SQLite holds no row locks, so a racer can still move a candidate after the lock select:
    # the flip's own guard must reject it and RETURNING must report it as unclaimed.
    set_workflow_status(dbos._sys_db, ids["p0"][1], WorkflowStatusString.SUCCESS.value)
    moved_late = threading.Event()

    def before_update(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if (
            threading.get_ident() == sweeper
            and not moved_late.is_set()
            and statement.lstrip().upper().startswith("UPDATE")
        ):
            moved_late.set()  # Set first: resume_workflows itself runs an UPDATE
            dbos._sys_db.resume_workflows([ids["p0"][2]], queue_name=resume_target)

    event.listen(dbos._sys_db.engine, "before_cursor_execute", before_update)
    try:
        assert (
            dbos._sys_db.start_queued_partitioned_workflows(
                queue, GlobalParams.executor_id, GlobalParams.app_version
            )
            == []
        )
    finally:
        event.remove(dbos._sys_db.engine, "before_cursor_execute", before_update)
    assert moved_late.is_set()
    late_status = dbos._sys_db.get_workflow_status(ids["p0"][2])
    assert late_status is not None
    assert late_status["status"] == WorkflowStatusString.ENQUEUED.value


def test_partitioned_batch_dequeue_contention(
    dbos: DBOS, skip_with_sharding: None
) -> None:
    """Two workers batch-dequeueing concurrently never co-admit into a
    partition: candidates are heads only, so racing flips target the same row
    and SKIP LOCKED/status rechecks make one side lose."""

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-race-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    partitions = [f"p{i}" for i in range(4)]
    ids = _enqueue_partition_rows(dbos, batch_wf, queue_name, "race", partitions, 2)

    barrier = threading.Barrier(2)

    def call(slot: int) -> List[str]:
        barrier.wait()
        return dbos._sys_db.start_queued_partitioned_workflows(
            queue, f"executor-{slot}", GlobalParams.app_version
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(call, slot) for slot in range(2)]
        # future.result() re-raises: a racer that dies must fail the test, not silently return nothing
        admitted = [id for future in futures for id in future.result()]

    # Whichever racer wins each head, every head is claimed exactly once and no follower is
    assert sorted(admitted) == sorted(ids[p][0] for p in partitions)
    with dbos._sys_db.engine.begin() as c:
        rows = c.execute(
            sa.select(
                SystemSchema.workflow_status.c.queue_partition_key, sa.func.count()
            )
            .where(SystemSchema.workflow_status.c.queue_name == queue_name)
            .where(
                SystemSchema.workflow_status.c.status
                == WorkflowStatusString.PENDING.value
            )
            .group_by(SystemSchema.workflow_status.c.queue_partition_key)
        ).fetchall()
    # The returned IDs match the rows actually flipped: one PENDING per partition
    assert {key: count for key, count in rows} == {p: 1 for p in partitions}


# Sweeps whose heads differ lock disjoint rows, so the partition's lock and the re-picked head keep one PENDING per partition.
@pytest.mark.parametrize(
    "trigger, new_head_wins",
    [
        (DebugTriggers.DEBUG_TRIGGER_PARTITIONED_DEQUEUE_AFTER_CANDIDATES, False),
        (DebugTriggers.DEBUG_TRIGGER_PARTITIONED_DEQUEUE_BEFORE_LOCKS, True),
    ],
    ids=["holding-partition-lock", "before-partition-lock"],
)
def test_partitioned_batch_dequeue_missed_head_never_coadmits(
    dbos: DBOS,
    trigger: str,
    new_head_wins: bool,
    skip_with_sqlite: None,
) -> None:
    """A sweep that misses a new partition head never co-admits into that partition."""

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-newhead-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    partition = "p0"
    # Another partition, which the paused sweep's lock must not block.
    other = "p1"

    def enqueue(key: str, priority: int) -> str:
        return _enqueue_row(batch_wf, queue_name, partition=key, priority=priority)

    def sweep(executor_id: str) -> List[str]:
        return dbos._sys_db.start_queued_partitioned_workflows(
            queue, executor_id, GlobalParams.app_version
        )

    old_head = enqueue(partition, 5)

    paused = threading.Event()
    release = threading.Event()

    def pause_sweep_b() -> None:
        if threading.current_thread().name.startswith("sweep-b"):
            paused.set()
            release.wait(timeout=20)

    DebugTriggers.set_debug_trigger(trigger, DebugAction(callback=pause_sweep_b))
    try:
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="sweep-b") as pool:
            sweep_b = pool.submit(sweep, "executor-b")
            assert paused.wait(timeout=5)

            # A head the paused sweep never saw, outranking the one it chose.
            new_head = enqueue(partition, 1)
            other_head = enqueue(other, 5)
            claimed_a = sweep("executor-a")
            release.set()
            claimed_b = sweep_b.result()
    finally:
        release.set()
        DebugTriggers.clear_debug_triggers()

    if new_head_wins:
        assert claimed_a == [new_head, other_head]
        assert claimed_b == []
    else:
        assert claimed_a == [other_head]
        assert claimed_b == [old_head]
    assert _pending_by_partition(dbos, queue_name) == {partition: 1, other: 1}


def test_partitioned_batch_dequeue_keeps_committed_batches(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    """A batch that fails after an earlier batch committed still returns the committed claims."""

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-batchfail-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    partitions = ["p0", "p1", "p2"]
    ids = _enqueue_partition_rows(
        dbos, batch_wf, queue_name, "batchfail", partitions, 1
    )
    monkeypatch.setattr(type(dbos._sys_db), "PARTITIONED_DEQUEUE_BATCH_SIZE", 1)

    calls = 0

    def fail_second_batch() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("synthetic batch failure")

    def sweep() -> List[str]:
        return dbos._sys_db.start_queued_partitioned_workflows(
            queue, GlobalParams.executor_id, GlobalParams.app_version
        )

    DebugTriggers.set_debug_trigger(
        DebugTriggers.DEBUG_TRIGGER_PARTITIONED_DEQUEUE_AFTER_CANDIDATES,
        DebugAction(callback=fail_second_batch),
    )
    try:
        # The first batch committed, so its claim reaches dispatch; the failed batch and the one after it are left to the next poll.
        assert sweep() == [ids["p0"][0]]
        assert calls == 2
    finally:
        DebugTriggers.clear_debug_triggers()
    for partition, status in [
        ("p0", "PENDING"),
        ("p1", "ENQUEUED"),
        ("p2", "ENQUEUED"),
    ]:
        row = dbos._sys_db.get_workflow_status(ids[partition][0])
        assert row is not None and row["status"] == status

    # The rollback released the failed batch's partition lock, so the next sweep claims the rest.
    assert sweep() == [ids["p1"][0], ids["p2"][0]]


def test_partitioned_batch_dequeue_first_batch_failure_raises(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    """A batch that fails before any batch committed raises and claims nothing."""

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-batchfail-first-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    partitions = ["p0", "p1"]
    ids = _enqueue_partition_rows(
        dbos, batch_wf, queue_name, "batchfail-first", partitions, 1
    )
    monkeypatch.setattr(type(dbos._sys_db), "PARTITIONED_DEQUEUE_BATCH_SIZE", 1)

    def sweep() -> List[str]:
        return dbos._sys_db.start_queued_partitioned_workflows(
            queue, GlobalParams.executor_id, GlobalParams.app_version
        )

    DebugTriggers.set_debug_trigger(
        DebugTriggers.DEBUG_TRIGGER_PARTITIONED_DEQUEUE_AFTER_CANDIDATES,
        DebugAction().set_exception_to_throw(RuntimeError("synthetic batch failure")),
    )
    try:
        with pytest.raises(RuntimeError, match="synthetic batch failure"):
            sweep()
    finally:
        DebugTriggers.clear_debug_triggers()
    for partition in partitions:
        row = dbos._sys_db.get_workflow_status(ids[partition][0])
        assert row is not None
        assert row["status"] == WorkflowStatusString.ENQUEUED.value
    assert sweep() == [ids[p][0] for p in partitions]


def lost_reply_error() -> OperationalError:
    return OperationalError(
        statement=None,
        params=None,
        orig=BaseException("server closed the connection unexpectedly"),
        connection_invalidated=True,
    )


def test_queue_claim_lost_commit_reply(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A claim that commits but loses its reply still starts its workflow and frees its concurrency slot."""
    runs: Dict[str, int] = {}

    @DBOS.workflow()
    def lost_reply_wf(tag: str) -> str:
        runs[tag] = runs.get(tag, 0) + 1
        return tag

    queue = DBOS.register_queue(
        f"lost_reply_{uuid.uuid4().hex[:8]}",
        global_concurrency=1,
        polling_interval_sec=0.1,
    )
    sys_db_type = type(dbos._sys_db)
    original = sys_db_type.start_queued_workflows
    lost = threading.Event()

    def lose_reply(self: Any, q: Queue, *args: Any, **kwargs: Any) -> Any:
        result = original(self, q, *args, **kwargs)
        if q.name == queue.name and result[0] and not lost.is_set():
            lost.set()
            raise lost_reply_error()
        return result

    monkeypatch.setattr(sys_db_type, "start_queued_workflows", lose_reply)
    first = queue.enqueue(lost_reply_wf, "first")
    second = queue.enqueue(lost_reply_wf, "second")

    def both_done() -> None:
        assert first.get_status().status == WorkflowStatusString.SUCCESS.value
        assert second.get_status().status == WorkflowStatusString.SUCCESS.value

    retry_until_success(both_done)
    assert lost.is_set()
    assert runs == {"first": 1, "second": 1}


def test_partitioned_batch_dequeue_lost_commit_reply(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    """A batch whose commit landed but whose reply was lost is still returned for dispatch."""

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-lostreply-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    partitions = ["p0", "p1", "p2"]
    ids = _enqueue_partition_rows(
        dbos, batch_wf, queue_name, f"lostreply-{uuid.uuid4().hex[:8]}", partitions, 1
    )
    monkeypatch.setattr(type(dbos._sys_db), "PARTITIONED_DEQUEUE_BATCH_SIZE", 1)
    owner_xid = str(uuid.uuid4())
    ws = dbos._sys_db.tables.workflow_status
    calls = 0

    def lose_second_batch() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            # Stand in for the batch committing: claim its head under the sweep's token, then fail as a lost reply would.
            with dbos._sys_db.engine.begin() as c:
                c.execute(
                    sa.update(ws)
                    .where(ws.c.workflow_uuid == ids["p1"][0])
                    .values(
                        status=WorkflowStatusString.PENDING.value, owner_xid=owner_xid
                    )
                )
            raise lost_reply_error()

    DebugTriggers.set_debug_trigger(
        DebugTriggers.DEBUG_TRIGGER_PARTITIONED_DEQUEUE_AFTER_CANDIDATES,
        DebugAction(callback=lose_second_batch),
    )
    try:
        claimed = dbos._sys_db.start_queued_partitioned_workflows(
            queue,
            GlobalParams.executor_id,
            GlobalParams.app_version,
            owner_xid=owner_xid,
        )
    finally:
        DebugTriggers.clear_debug_triggers()
    assert claimed == [ids["p0"][0], ids["p1"][0]]
    row = dbos._sys_db.get_workflow_status(ids["p2"][0])
    assert row is not None and row["status"] == WorkflowStatusString.ENQUEUED.value


def test_partitioned_queue_fallback_routing(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A partitioned config the batched path does not support -- a rate limiter --
    routes to the per-partition sweep and drains. A zero worker limit (the
    pause-dequeue idiom) exhausts this worker's budget before either path runs.
    """

    @DBOS.workflow()
    def routed_wf(tag: str) -> str:
        return tag

    # Both are partition_concurrency=1 queues, so only the limiter / the pause excludes them.
    limiter_queue = DBOS.register_queue(
        f"limiter_fallback_{uuid.uuid4().hex[:8]}",
        partition_concurrency=1,
        partition_limiter={"limit": 10, "period": 60},
        polling_interval_sec=0.25,
    )
    paused_queue = DBOS.register_queue(
        f"paused_fallback_{uuid.uuid4().hex[:8]}",
        partition_concurrency=1,
        worker_concurrency=0,
        polling_interval_sec=0.25,
    )

    batched_queues: List[str] = []
    swept_queues: List[str] = []
    polled_queues: List[str] = []
    real_batched = dbos._sys_db.start_queued_partitioned_workflows
    real_single = dbos._sys_db.start_queued_workflows
    real_count = dbos._active_workflows_set.count_for_queue

    def spying_batched(queue_arg: Queue, *args: Any, **kwargs: Any) -> List[str]:
        batched_queues.append(queue_arg.name)
        return real_batched(queue_arg, *args, **kwargs)

    def spying_single(
        queue_arg: Queue, *args: Any, **kwargs: Any
    ) -> Tuple[List[str], Optional[DequeueStopReason]]:
        swept_queues.append(queue_arg.name)
        return real_single(queue_arg, *args, **kwargs)

    # Every dequeue branch counts this worker's running workflows before deciding what
    # to claim, so this records that a queue's worker reached the branch at all.
    def spying_count(queue_name: str) -> int:
        polled_queues.append(queue_name)
        return real_count(queue_name)

    monkeypatch.setattr(
        dbos._sys_db, "start_queued_partitioned_workflows", spying_batched
    )
    monkeypatch.setattr(dbos._sys_db, "start_queued_workflows", spying_single)
    monkeypatch.setattr(dbos._active_workflows_set, "count_for_queue", spying_count)

    handles = []
    for partition in ["p0", "p1"]:
        with SetEnqueueOptions(queue_partition_key=partition):
            handles.append(limiter_queue.enqueue(routed_wf, f"limited-{partition}"))
    with SetEnqueueOptions(queue_partition_key="p0"):
        paused_handle = paused_queue.enqueue(routed_wf, "paused")

    for handle in handles:
        assert handle.get_result()

    def limiter_queue_swept() -> None:
        assert limiter_queue.name in swept_queues

    retry_until_success(limiter_queue_swept, interval=0.1, max_attempts=100)
    assert limiter_queue.name not in batched_queues

    # Wait for proof the paused queue's worker actually polled, so the assertions below
    # record that its zero budget stopped it rather than that it never got a turn.
    def paused_queue_polled() -> None:
        assert paused_queue.name in polled_queues

    retry_until_success(paused_queue_polled, interval=0.1, max_attempts=100)
    assert paused_queue.name not in batched_queues
    assert paused_queue.name not in swept_queues
    assert paused_handle.get_status().status == WorkflowStatusString.ENQUEUED.value


def test_partitioned_batch_dequeue_version_gating(
    dbos: DBOS, skip_with_sharding: None
) -> None:
    """The batched path dequeues only rows of this worker's app version, plus
    version-less rows while this worker runs the latest registered version. A
    partition holding no eligible row is skipped without disturbing the others."""

    @DBOS.workflow()
    def batch_wf(value: str) -> None:
        pass

    queue_name = f"unpolled-ver-{uuid.uuid4().hex[:8]}"
    queue = unpolled_queue(queue_name, partition_concurrency=1)
    ids = _enqueue_partition_rows(dbos, batch_wf, queue_name, "ver", ["p0", "p1"], 3)

    ws = dbos._sys_db.tables.workflow_status

    def pin_version(wfid: str, version: Any) -> None:
        with dbos._sys_db.engine.begin() as c:
            c.execute(
                sa.update(ws)
                .where(*dbos._sys_db._wf(ws, wfid))
                .values(application_version=version)
            )

    pin_version(ids["p0"][0], "some-other-version")
    pin_version(ids["p0"][1], GlobalParams.app_version)
    pin_version(ids["p0"][2], None)
    # p1 is entirely ineligible: its head probe yields nothing, so the partition never appears below.
    for wfid in ids["p1"]:
        pin_version(wfid, "some-other-version")

    def start() -> List[str]:
        return dbos._sys_db.start_queued_partitioned_workflows(
            queue, GlobalParams.executor_id, GlobalParams.app_version
        )

    # The other-version row is invisible, so the head is row 1; version-less row 2 follows once it completes (this worker is latest).
    assert start() == [ids["p0"][1]]
    set_workflow_status(dbos._sys_db, ids["p0"][1], WorkflowStatusString.SUCCESS.value)
    assert start() == [ids["p0"][2]]

    # Registering a newer version demotes this worker: version-less rows now belong to the newer one.
    set_workflow_status(dbos._sys_db, ids["p0"][2], WorkflowStatusString.ENQUEUED.value)
    pin_version(
        ids["p0"][2], None
    )  # dequeueing it above stamped this worker's version on
    now_ms = int(time.time() * 1000)
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.insert(dbos._sys_db.tables.application_versions).values(
                **dbos._sys_db._global_values(),
                version_id="newer-than-this-worker",
                version_name="newer-than-this-worker",
                version_timestamp=now_ms + 3_600_000,
                created_at=now_ms,
            )
        )
    assert start() == []


def test_get_queue_partitions_query_plan(
    dbos: DBOS, skip_with_sqlite: None, skip_with_sharding: None
) -> None:
    """The app-scoped partition walk must run index-only on the v3 partition index,
    which carries application_name so no partition probe reads the table."""
    queue_name = f"partition-plan-{uuid.uuid4().hex[:8]}"
    partitions = [f"p{i:03d}" for i in range(200)]
    ws = SystemSchema.workflow_status
    now = int(time.time() * 1000)
    rows = [
        {
            "workflow_uuid": f"{queue_name}-{partition}-{i}",
            "name": "plan_probe",
            "status": "ENQUEUED",
            "created_at": now,
            "updated_at": now,
            "queue_name": queue_name,
            "queue_partition_key": partition,
            "application_name": dbos._sys_db.app_name,
        }
        for partition in partitions
        for i in range(2)
    ] + [
        {
            "workflow_uuid": f"{queue_name}-done-{i}",
            "name": "plan_probe",
            "status": "SUCCESS",
            "created_at": now,
            "updated_at": now,
            "queue_name": None,
            "queue_partition_key": None,
            "application_name": dbos._sys_db.app_name,
        }
        for i in range(1000)
    ]
    with dbos._sys_db.engine.begin() as conn:
        conn.execute(sa.insert(ws), rows)

    captured: List[Any] = []

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if "recursive" in statement.lower():
            captured.append((statement, parameters))

    from sqlalchemy import event

    event.listen(dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    try:
        assert dbos._sys_db.get_queue_partitions(queue_name) == partitions
    finally:
        event.remove(
            dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    assert captured
    statement, parameters = captured[0]
    assert "application_name" in statement
    details = explain_with_index_scans_only(
        dbos, "workflow_status", statement, parameters
    )
    assert any(
        "Index Only Scan using idx_workflow_status_partition_dequeue_v3" in d
        for d in details
    ), details


def test_partitioned_dequeue_pending_probe_query_plan(
    dbos: DBOS, skip_with_sqlite: None, skip_with_sharding: None
) -> None:
    """The partitioned sweep's "no PENDING workflow in this partition" check must stay one
    index probe per partition. Planned as an anti join, Postgres may instead hash every
    PENDING row of the queue (plus every dead index entry since the last vacuum) on each
    sweep that sees a waiting head, and which plan it picks flips with each ANALYZE."""
    queue = unpolled_queue(
        f"pending-probe-plan-{uuid.uuid4().hex[:8]}", partition_concurrency=1
    )
    ws = SystemSchema.workflow_status
    now = int(time.time() * 1000)
    app = dbos._sys_db.app_name

    def row(id: str, status: str, partition: str) -> dict[str, Any]:
        return {
            "workflow_uuid": f"{queue.name}-{id}",
            "name": "plan_probe",
            "status": status,
            "created_at": now,
            "updated_at": now,
            "queue_name": queue.name,
            "queue_partition_key": partition,
            "application_name": app,
            "application_version": GlobalParams.app_version,
        }

    # Many running partitions, and three waiting heads behind three of them.
    rows = [row(f"running-{i}", "PENDING", f"p{i:04d}") for i in range(1000)]
    rows += [row(f"waiting-{i}", "ENQUEUED", f"p{i:04d}") for i in range(3)]
    with dbos._sys_db.engine.begin() as conn:
        conn.execute(sa.insert(ws), rows)

    captured: List[Any] = []

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if "recursive" in statement.lower():
            captured.append((statement, parameters))

    from sqlalchemy import event

    event.listen(dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    try:
        assert (
            dbos._sys_db.start_queued_partitioned_workflows(
                queue, GlobalParams.executor_id, GlobalParams.app_version, 8
            )
            == []
        )
    finally:
        event.remove(
            dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    assert captured
    statement, parameters = captured[0]
    with dbos._sys_db.engine.begin() as conn:
        conn.exec_driver_sql(f'ANALYZE "{dbos._sys_db.schema}".workflow_status')
        plan = conn.exec_driver_sql(f"EXPLAIN {statement}", parameters).fetchall()
    details = [str(r[0]) for r in plan]
    assert not [d for d in details if "Anti Join" in d], details
    # Postgres 17 prints the probe as "NOT EXISTS(SubPlan n)", earlier versions as "NOT (SubPlan n)".
    assert any("NOT" in d and "SubPlan" in d for d in details), details


def test_rate_limiter_query_plan(dbos: DBOS, skip_with_sharding: None) -> None:
    """The limiter's remaining-slots count must seek idx_workflow_status_rate_limited on
    both of its columns, else it rescans every workflow the queue ever rate-limited."""

    queue = unpolled_queue(
        f"limiter-plan-{uuid.uuid4().hex[:8]}", limiter={"limit": 5, "period": 60}
    )

    captured: List[Any] = []

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        # The remaining-slots count is the only rate_limited read the sweep emits.
        if (
            statement.strip().startswith("SELECT count(*)")
            and "rate_limited" in statement
        ):
            captured.append((statement, parameters))

    from sqlalchemy import event

    event.listen(dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    try:
        assert (
            dbos._sys_db.start_queued_workflows(
                queue, GlobalParams.executor_id, GlobalParams.app_version, None
            )[0]
            == []
        )
    finally:
        event.remove(
            dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    assert captured
    statement, parameters = captured[0]

    # Plan against a populated, freshly analyzed table. On an empty one every
    # candidate plan costs about nothing, so the winner turns on whatever row
    # estimate autoanalyze last wrote for the shared test database -- which is a
    # coin flip, not a property of the query.
    ws = SystemSchema.workflow_status
    now = int(time.time() * 1000)
    rows = [
        {
            "workflow_uuid": f"plan-{i}-{uuid.uuid4()}",
            "name": "plan_probe",
            "status": "SUCCESS",
            "created_at": now,
            "updated_at": now,
            # A tenth of the table is rate-limited on this queue, so the partial
            # index is small relative to the heap, as it is in production.
            "queue_name": queue.name if i % 10 == 0 else f"other-queue-{i % 7}",
            "rate_limited": i % 10 == 0,
            "started_at_epoch_ms": now - (i % 50),
        }
        for i in range(1000)
    ]
    with dbos._sys_db.engine.begin() as conn:
        conn.execute(sa.insert(ws), rows)
    with dbos._sys_db.engine.begin() as conn:
        if using_sqlite():
            conn.exec_driver_sql("ANALYZE")
            plan = conn.exec_driver_sql(
                f"EXPLAIN QUERY PLAN {statement}", parameters
            ).fetchall()
        else:
            conn.exec_driver_sql(f'ANALYZE "{dbos._sys_db.schema}".workflow_status')
            plan = conn.exec_driver_sql(f"EXPLAIN {statement}", parameters).fetchall()
    details = [str(row[-1]) for row in plan]
    assert any("idx_workflow_status_rate_limited" in d for d in details)
    # The window bound must ride the index too: as an index condition, not a filter applied after every rate-limited row is fetched.
    assert any(
        "started_at_epoch_ms" in d
        for d in details
        if "Index Cond" in d or "USING INDEX" in d
    )
    assert not [d for d in details if d.startswith("SCAN") or "Seq Scan" in d]


def test_idle_queue_poll_skips_dequeue(dbos: DBOS, skip_with_sharding: None) -> None:
    """A poll of a queue with nothing enqueued is one probe: it runs no dequeue (no version
    read, partition walk, or claim). A workflow enqueued later still starts on a later poll.
    """

    @DBOS.workflow()
    def workflow(x: int) -> int:
        return x

    queues = {
        "partitioned": DBOS.register_queue(
            f"idle-partitioned-{uuid.uuid4().hex[:8]}",
            partition_concurrency=1,
            polling_interval_sec=0.01,
        ),
        "limited": DBOS.register_queue(
            f"idle-limited-{uuid.uuid4().hex[:8]}",
            global_concurrency=2,
            polling_interval_sec=0.01,
        ),
    }
    threads = {f"queue-worker-{q.name}" for q in queues.values()}
    statements: List[str] = []
    polls: Dict[str, int] = {}
    lock = threading.Lock()
    poll_queue = dbos._sys_db.poll_queue

    def counting_poll_queue(queue: Queue, **kwargs: Any) -> Any:
        result = poll_queue(queue, **kwargs)
        name = threading.current_thread().name
        with lock:
            polls[name] = polls.get(name, 0) + 1
        return result

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if threading.current_thread().name in threads:
            with lock:
                statements.append(statement)

    def each_worker_polled_idle() -> None:
        with lock:
            assert all(polls.get(t, 0) >= 3 for t in threads), polls

    from sqlalchemy import event

    event.listen(dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    setattr(dbos._sys_db, "poll_queue", counting_poll_queue)
    try:
        retry_until_success(each_worker_polled_idle, interval=0.1, max_attempts=100)
    finally:
        delattr(dbos._sys_db, "poll_queue")
        event.remove(
            dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    with lock:
        polled = list(statements)
    dequeue_reads = ("recursive", "count(", "for update", "application_versions")
    assert not [s for s in polled if any(r in s.lower() for r in dequeue_reads)]

    with SetEnqueueOptions(queue_partition_key="p"):
        partitioned = queues["partitioned"].enqueue(workflow, 1)
    limited = queues["limited"].enqueue(workflow, 2)
    assert partitioned.get_result() == 1
    assert limited.get_result() == 2


def test_full_worker_poll_skips_probe(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    """A worker at its concurrency cap reloads its config but never probes for enqueued work."""
    started = threading.Event()
    release = threading.Event()

    @DBOS.workflow()
    def blocked(x: int) -> int:
        started.set()
        release.wait()
        return x

    queue = DBOS.register_queue(
        f"full-{uuid.uuid4().hex[:8]}", worker_concurrency=1, polling_interval_sec=0.01
    )
    thread = f"queue-worker-{queue.name}"
    first = queue.enqueue(blocked, 1)
    # Once its body runs, the first workflow counts against the worker's cap.
    assert started.wait(timeout=10)
    second = queue.enqueue(blocked, 2)

    statements: List[str] = []
    polls = 0
    lock = threading.Lock()
    poll_queue = dbos._sys_db.poll_queue

    def counting_poll_queue(queue: Queue, **kwargs: Any) -> Any:
        nonlocal polls
        result = poll_queue(queue, **kwargs)
        if threading.current_thread().name == thread:
            with lock:
                polls += 1
        return result

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if threading.current_thread().name == thread:
            with lock:
                statements.append(statement)

    def polled_while_full() -> None:
        with lock:
            assert polls >= 3, polls

    sa_event.listen(dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    monkeypatch.setattr(dbos._sys_db, "poll_queue", counting_poll_queue)
    try:
        retry_until_success(polled_while_full, interval=0.1, max_attempts=100)
    finally:
        monkeypatch.undo()
        sa_event.remove(
            dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    with lock:
        polled = list(statements)
    # Only the config reload ran; a probe or dequeue would read workflow_status.
    assert polled and not [s for s in polled if "workflow_status" in s], polled
    assert second.get_status().status == WorkflowStatusString.ENQUEUED.value

    release.set()
    assert first.get_result() == 1
    assert second.get_result() == 2


def test_idle_queue_probe_query_plan(
    dbos: DBOS,
    request: pytest.FixtureRequest,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    """The idle-queue probe runs on every poll of every queue, so it must read
    idx_workflow_status_in_flight_v2 under the default planner settings. With ENQUEUED rows
    on other queues, a LIMIT 1 in no index order can plan a sequential scan betting on an
    early match, which reads the whole table when this queue has none."""
    # Held in memory only: no row to reload and no worker thread, so a poll is the probe alone.
    idle = Queue(
        f"probe-idle-{uuid.uuid4().hex[:8]}",
        database_backed_queue=False,
        token=_INTERNAL_QUEUE_CONSTRUCTION,
    )
    busy = f"probe-busy-{uuid.uuid4().hex[:8]}"
    table = f'"{dbos._sys_db.schema}".workflow_status'
    app = dbos._sys_db.app_name

    def drop_probe_rows() -> None:
        # The reset's DELETE leaves these rows' index bloat, which flips later plan tests on this worker to other indexes.
        with dbos._sys_db.engine.begin() as conn:
            conn.exec_driver_sql(
                f"DELETE FROM {table} WHERE queue_name IN ('{idle.name}', '{busy}')"
            )
        with dbos._sys_db.engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as conn:
            conn.exec_driver_sql(f"VACUUM FULL {table}")

    request.addfinalizer(drop_probe_rows)
    with dbos._sys_db.engine.begin() as conn:
        for queue_name, status, count in [
            (idle.name, "SUCCESS", 100_000),
            (busy, "ENQUEUED", 30_000),
        ]:
            conn.exec_driver_sql(
                f"""INSERT INTO {table} (workflow_uuid, status, name, queue_name,
                    application_name, inputs, serialization, created_at, updated_at)
                SELECT '{queue_name}-' || g, '{status}', 'plan_probe', '{queue_name}',
                    '{app}', '[]', 'json', g, g
                FROM generate_series(1, {count}) g"""
            )

    captured: List[Any] = []
    caller = threading.current_thread()

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if threading.current_thread() is caller:
            captured.append((statement, parameters))

    from sqlalchemy import event

    event.listen(dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    try:
        assert dbos._sys_db.poll_queue(idle) == (idle, [])
    finally:
        event.remove(
            dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    assert len(captured) == 1
    statement, parameters = captured[0]
    with dbos._sys_db.engine.begin() as conn:
        conn.exec_driver_sql(f"ANALYZE {table}")
        plan = conn.exec_driver_sql(f"EXPLAIN {statement}", parameters).fetchall()
    details = [str(r[0]) for r in plan]
    assert any(
        "Index Only Scan using idx_workflow_status_in_flight_v2" in d for d in details
    ), details
    assert not [d for d in details if "Seq Scan" in d], details

    with dbos._sys_db.engine.begin() as conn:
        conn.exec_driver_sql(
            f"UPDATE {table} SET status = 'ENQUEUED' WHERE workflow_uuid = '{idle.name}-1'"
        )
    assert dbos._sys_db.poll_queue(idle) == (idle, [None])


def test_pending_count_query_plan(
    dbos: DBOS, skip_with_sqlite: None, skip_with_sharding: None
) -> None:
    """The global-concurrency PENDING count runs each poll, so it must run index-only on
    idx_workflow_status_in_flight_v2 rather than fetch every running workflow's row."""

    queue = unpolled_queue(f"pending-plan-{uuid.uuid4().hex[:8]}", concurrency=5)

    captured: List[Any] = []

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        # With no limiter configured, the global PENDING count is the only count the sweep emits.
        if statement.strip().startswith("SELECT count(*)"):
            captured.append((statement, parameters))

    from sqlalchemy import event

    event.listen(dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    try:
        assert (
            dbos._sys_db.start_queued_workflows(
                queue, GlobalParams.executor_id, GlobalParams.app_version, None
            )[0]
            == []
        )
    finally:
        event.remove(
            dbos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    assert captured
    statement, parameters = captured[0]
    assert "application_name" in statement

    # All PENDING with scattered created_at, a tenth on this queue: idx_workflow_status_pending would read ten times the rows in random heap order.
    ws = SystemSchema.workflow_status
    now = int(time.time() * 1000)
    rows = [
        {
            "workflow_uuid": f"pending-plan-{i}-{uuid.uuid4()}",
            "name": "plan_probe",
            "status": "PENDING",
            "created_at": now - (i * 7919) % 1000,
            "updated_at": now,
            "queue_name": queue.name if i % 10 == 0 else f"other-queue-{i % 7}",
            "application_name": dbos._sys_db.app_name,
        }
        for i in range(1000)
    ]
    with dbos._sys_db.engine.begin() as conn:
        conn.execute(sa.insert(ws), rows)
    details = explain_with_index_scans_only(
        dbos, "workflow_status", statement, parameters
    )
    assert any(
        "Index Only Scan using idx_workflow_status_in_flight_v2" in d for d in details
    ), details


def test_partitioned_queue_global_exclusivity(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite_imprecise_time: None,
) -> None:
    """End-to-end partition_concurrency=1: the queue worker dispatches to the batched path, and a
    partition runs strictly one workflow at a time in FIFO order, gated globally (no
    worker_concurrency is set, so only the PENDING-row check holds followers back)."""

    order_lock = threading.Lock()
    execution_order: List[str] = []
    blocking_event = threading.Event()
    waiting_event = threading.Event()

    @DBOS.workflow()
    def head_workflow() -> str:
        with order_lock:
            execution_order.append("head")
        waiting_event.set()
        blocking_event.wait()
        assert DBOS.workflow_id
        return DBOS.workflow_id

    @DBOS.workflow()
    def tagged_workflow(tag: str) -> str:
        with order_lock:
            execution_order.append(tag)
        return tag

    queue = DBOS.register_queue(
        f"exclusive_{uuid.uuid4().hex[:8]}",
        partition_concurrency=1,
        polling_interval_sec=0.25,
    )

    # Every other batched-path test calls the sweep directly, so this is what pins the dispatch itself.
    batched_queues: List[str] = []
    real_batched = dbos._sys_db.start_queued_partitioned_workflows

    def spying_batched(queue_arg: Queue, *args: Any, **kwargs: Any) -> List[str]:
        batched_queues.append(queue_arg.name)
        return real_batched(queue_arg, *args, **kwargs)

    monkeypatch.setattr(
        dbos._sys_db, "start_queued_partitioned_workflows", spying_batched
    )

    with SetEnqueueOptions(queue_partition_key="a"):
        head_handle = queue.enqueue(head_workflow)
        follower_1 = queue.enqueue(tagged_workflow, "a1")
        follower_2 = queue.enqueue(tagged_workflow, "a2")
    with SetEnqueueOptions(queue_partition_key="b"):
        other_handle = queue.enqueue(tagged_workflow, "b1")

    waiting_event.wait()
    # Partition b drains while a's head blocks; its completion proves a full sweep ran, making the follower assertions meaningful.
    assert other_handle.get_result() == "b1"
    assert follower_1.get_status().status == WorkflowStatusString.ENQUEUED.value
    assert follower_2.get_status().status == WorkflowStatusString.ENQUEUED.value

    blocking_event.set()
    assert head_handle.get_result()
    assert follower_1.get_result() == "a1"
    assert follower_2.get_result() == "a2"
    assert [tag for tag in execution_order if tag != "b1"] == ["head", "a1", "a2"]
    assert queue.name in batched_queues
    assert queue_entries_are_cleaned_up(dbos)


def test_polling_interval(dbos: DBOS, skip_with_sharding: None) -> None:
    DBOS.register_queue("queue", polling_interval_sec=0.1)

    @DBOS.workflow()
    def workflow() -> str:
        assert DBOS.workflow_id
        return DBOS.workflow_id

    assert DBOS.enqueue_workflow("queue", workflow).get_result()

    for _ in range(10):
        start_time = time.time()
        assert DBOS.enqueue_workflow("queue", workflow).get_result(
            polling_interval_sec=0.1
        )
        assert time.time() - start_time < 1.0


def test_listen_queue(
    dbos: DBOS, config: DBOSConfig, skip_with_sqlite_imprecise_time: None
) -> None:
    DBOS.destroy(destroy_registry=True)
    DBOS(config=config)

    @DBOS.workflow()
    def workflow() -> str:
        assert DBOS.workflow_id
        return DBOS.workflow_id

    queue_list = ["queue_one"]
    DBOS.listen_queues(queue_list)
    DBOS.launch()
    DBOS.register_queue("queue_one")
    DBOS.register_queue("queue_two")

    # While only listening to queue one, only workflows enqueued there execute
    handle_one = DBOS.enqueue_workflow("queue_one", workflow)
    handle_two = DBOS.enqueue_workflow("queue_two", workflow)
    assert handle_one.get_result()
    assert handle_two.get_status().status == "ENQUEUED"

    DBOS.destroy()
    DBOS(config=config)
    DBOS.listen_queues(["queue_two"])
    DBOS.launch()

    # Listening to queue two completes its workflows
    assert DBOS.retrieve_workflow(handle_two.workflow_id).get_result()
    # Verify the internal queue works
    assert DBOS.fork_workflow(handle_two.workflow_id, 0).get_result()


def test_wait_first_queue(dbos: DBOS) -> None:
    num_tasks = 5
    DBOS.register_queue("wait_first_queue", concurrency=num_tasks)

    go_events = [threading.Event() for _ in range(num_tasks)]
    consumed_events = [threading.Event() for _ in range(num_tasks)]

    @DBOS.workflow()
    def process_task(task_id: int) -> str:
        go_events[task_id].wait()
        return f"result-{task_id}"

    @DBOS.workflow()
    def process_tasks() -> List[str]:
        handles: List[WorkflowHandle[str]] = []
        for i in range(num_tasks):
            handle = DBOS.enqueue_workflow("wait_first_queue", process_task, i)
            handles.append(handle)

        results: List[str] = []
        remaining = list(handles)
        for round_idx in range(num_tasks):
            completed = DBOS.wait_first(remaining)
            results.append(completed.get_result())
            remaining = [h for h in remaining if h.workflow_id != completed.workflow_id]
            consumed_events[round_idx].set()
        return results

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = dbos.start_workflow(process_tasks)

    # Release tasks in reverse order, waiting for each to be consumed
    for round_idx, task_id in enumerate(reversed(range(num_tasks))):
        go_events[task_id].set()
        consumed_events[round_idx].wait()

    result = handle.get_result()
    expected = [f"result-{i}" for i in reversed(range(num_tasks))]
    assert result == expected

    # Verify the steps are correct:
    # 5 enqueue steps + 5 (waitFirst, getResult) pairs = 15 steps
    steps = DBOS.list_workflow_steps(wfid)
    assert len(steps) == num_tasks * 3

    # First num_tasks steps are the enqueues
    for i in range(num_tasks):
        assert steps[i]["function_id"] == i + 1
        assert steps[i]["function_name"] == process_task.__qualname__
        assert steps[i]["child_workflow_id"] is not None

    # Remaining steps alternate between waitFirst and getResult
    for i in range(num_tasks):
        wait_step = steps[num_tasks + i * 2]
        result_step = steps[num_tasks + i * 2 + 1]
        assert wait_step["function_name"] == "DBOS.waitFirst"
        assert result_step["function_name"] == "DBOS.getResult"

    # Fork from the last waitFirst step and verify same result
    last_wait_first_step = steps[num_tasks + (num_tasks - 1) * 2]["function_id"]
    forked_handle = DBOS.fork_workflow(wfid, last_wait_first_step)
    assert forked_handle.get_result() == expected

    assert queue_entries_are_cleaned_up(dbos)


def test_delayed_promotion_query_plan(
    dbos: DBOS, skip_with_sqlite: None, skip_with_sharding: None
) -> None:
    """Even a generic plan must be able to find due workflows by the partial index."""
    sys_db = dbos._sys_db
    statements: List[str] = []
    test_thread = threading.current_thread()

    def record(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        if threading.current_thread() is test_thread and statement.startswith("UPDATE"):
            statements.append(statement)

    sa_event.listen(sys_db.engine, "before_cursor_execute", record)
    try:
        sys_db.transition_delayed_workflows()
    finally:
        sa_event.remove(sys_db.engine, "before_cursor_execute", record)

    # Number psycopg's named binds or pg8000's positional binds as Postgres sees them.
    (update,) = statements
    positions = itertools.count(1)
    generic = re.sub(r"%(?:\(\w+\))?s", lambda _: f"${next(positions)}", update)
    with sys_db.engine.begin() as conn:
        if (conn.dialect.server_version_info or ()) < (16,):
            pytest.skip("EXPLAIN (GENERIC_PLAN) requires Postgres 16")
        # Test eligibility without loading rows that leave index bloat for later tests.
        conn.exec_driver_sql("SET LOCAL enable_seqscan = off")
        plan = conn.exec_driver_sql(f"EXPLAIN (GENERIC_PLAN) {generic}").scalars()
        details = "\n".join(plan)
        assert "idx_workflow_status_delayed" in details, details


def test_delay(
    dbos: DBOS, client: DBOSClient, skip_with_sqlite_imprecise_time: None
) -> None:
    # dequeued_at is database-stamped and delay_until_epoch_ms is not, so the
    # assertions below need the two clocks at the same resolution.
    DBOS.register_queue("test_delay_queue", polling_interval_sec=0.1)

    @DBOS.workflow()
    def test_workflow() -> None:
        pass

    delay_seconds = 2.0

    # Test via SetEnqueueOptions
    t_before = int(time.time() * 1000)
    with SetEnqueueOptions(delay_seconds=delay_seconds):
        handle = DBOS.enqueue_workflow("test_delay_queue", test_workflow)
    t_after = int(time.time() * 1000)

    status = handle.get_status()
    assert status.status == WorkflowStatusString.DELAYED.value
    assert status.delay_until_epoch_ms is not None
    assert status.delay_until_epoch_ms >= t_before + int(delay_seconds * 1000)
    assert status.delay_until_epoch_ms <= t_after + int(delay_seconds * 1000)

    handle.get_result()

    final_status = handle.get_status()
    assert final_status.status == WorkflowStatusString.SUCCESS.value
    assert final_status.dequeued_at is not None
    assert final_status.dequeued_at >= status.delay_until_epoch_ms

    # Test via client enqueue
    t_before = int(time.time() * 1000)
    client_handle: WorkflowHandle[None] = client.enqueue(
        {
            "queue_name": "test_delay_queue",
            "workflow_name": test_workflow.__qualname__,
            "delay_seconds": delay_seconds,
        }
    )
    t_after = int(time.time() * 1000)

    client_status = client_handle.get_status()
    assert client_status.status == WorkflowStatusString.DELAYED.value
    assert client_status.delay_until_epoch_ms is not None
    assert client_status.delay_until_epoch_ms >= t_before + int(delay_seconds * 1000)
    assert client_status.delay_until_epoch_ms <= t_after + int(delay_seconds * 1000)

    client_handle.get_result()

    final_client_status = client_handle.get_status()
    assert final_client_status.status == WorkflowStatusString.SUCCESS.value
    assert final_client_status.dequeued_at is not None
    assert final_client_status.dequeued_at >= client_status.delay_until_epoch_ms

    # Delayed workflows appear in list_workflows and list_queued_workflows
    with SetEnqueueOptions(delay_seconds=60.0):
        listed_handle = DBOS.enqueue_workflow("test_delay_queue", test_workflow)
    all_workflows = DBOS.list_workflows(status=WorkflowStatusString.DELAYED.value)
    assert any(w.workflow_id == listed_handle.workflow_id for w in all_workflows)
    queued_workflows = DBOS.list_queued_workflows()
    assert any(w.workflow_id == listed_handle.workflow_id for w in queued_workflows)

    # wait_first treats DELAYED as active and unblocks when it completes
    with SetEnqueueOptions(delay_seconds=1.0):
        wait_handle = DBOS.enqueue_workflow("test_delay_queue", test_workflow)
    assert wait_handle.get_status().status == WorkflowStatusString.DELAYED.value
    completed = DBOS.wait_first([wait_handle])
    assert completed.workflow_id == wait_handle.workflow_id
    completed.get_result()
    assert completed.get_status().status == WorkflowStatusString.SUCCESS.value

    if using_sharding():
        return
    # Deduplication: a second enqueue with the same dedup ID should fail while DELAYED
    dedup_id = str(uuid.uuid4())
    with SetEnqueueOptions(delay_seconds=60.0, deduplication_id=dedup_id):
        dedup_handle = DBOS.enqueue_workflow("test_delay_queue", test_workflow)
    assert dedup_handle.get_status().status == WorkflowStatusString.DELAYED.value
    with pytest.raises(DBOSQueueDeduplicatedError):
        with SetEnqueueOptions(delay_seconds=60.0, deduplication_id=dedup_id):
            DBOS.enqueue_workflow("test_delay_queue", test_workflow)


def test_delay_cancel_resume_list(dbos: DBOS) -> None:
    DBOS.register_queue("test_delay_cancel_resume_queue", polling_interval_sec=0.1)

    @DBOS.workflow()
    def test_workflow() -> str:
        return "done"

    # Cancel a DELAYED workflow — it should never run
    with SetEnqueueOptions(delay_seconds=60.0):
        cancel_handle = DBOS.enqueue_workflow(
            "test_delay_cancel_resume_queue", test_workflow
        )
    assert cancel_handle.get_status().status == WorkflowStatusString.DELAYED.value
    DBOS.cancel_workflow(cancel_handle.workflow_id)
    assert cancel_handle.get_status().status == WorkflowStatusString.CANCELLED.value

    # Verify it never appears in the queue after cancellation
    queued = DBOS.list_queued_workflows()
    assert not any(w.workflow_id == cancel_handle.workflow_id for w in queued)

    # Resume a DELAYED workflow — it should run immediately, bypassing the delay
    with SetEnqueueOptions(delay_seconds=60.0):
        resume_handle = DBOS.enqueue_workflow(
            "test_delay_cancel_resume_queue", test_workflow
        )
    assert resume_handle.get_status().status == WorkflowStatusString.DELAYED.value
    DBOS.resume_workflow(resume_handle.workflow_id)
    assert resume_handle.get_result() == "done"
    final = resume_handle.get_status()
    assert final.status == WorkflowStatusString.SUCCESS.value


def test_set_workflow_delay(dbos: DBOS) -> None:
    DBOS.register_queue("test_set_workflow_delay_queue", polling_interval_sec=0.1)

    @DBOS.workflow()
    def test_workflow() -> str:
        return "done"

    # Enqueue with a long delay, then shorten it with set_workflow_delay
    with SetEnqueueOptions(delay_seconds=600.0):
        handle = DBOS.enqueue_workflow("test_set_workflow_delay_queue", test_workflow)
    assert handle.get_status().status == WorkflowStatusString.DELAYED.value

    # Use delay_seconds to set a short delay
    DBOS.set_workflow_delay(handle.workflow_id, delay_seconds=0.5)
    status = handle.get_status()
    assert status.status == WorkflowStatusString.DELAYED.value
    # The delay should have been shortened
    assert status.delay_until_epoch_ms is not None
    assert status.delay_until_epoch_ms < int(time.time() * 1000) + 5000

    # Should complete after the short delay
    assert handle.get_result() == "done"
    assert handle.get_status().status == WorkflowStatusString.SUCCESS.value

    # Test with delay_until_epoch_ms (absolute timestamp)
    with SetEnqueueOptions(delay_seconds=600.0):
        handle2 = DBOS.enqueue_workflow("test_set_workflow_delay_queue", test_workflow)
    assert handle2.get_status().status == WorkflowStatusString.DELAYED.value

    soon = int(time.time() * 1000) + 500  # 0.5 seconds from now
    DBOS.set_workflow_delay(handle2.workflow_id, delay_until_epoch_ms=soon)
    status2 = handle2.get_status()
    assert status2.status == WorkflowStatusString.DELAYED.value
    assert status2.delay_until_epoch_ms == soon

    assert handle2.get_result() == "done"
    assert handle2.get_status().status == WorkflowStatusString.SUCCESS.value


def test_enqueued_async_workflow_survives_gc(dbos: DBOS) -> None:
    """Regression test for https://github.com/dbos-inc/dbos-transact-py/issues/710"""

    entered = threading.Event()
    interrupted: List[str] = []
    loops: List[asyncio.AbstractEventLoop] = []
    fut_refs: List["weakref.ref[asyncio.Future[str]]"] = []

    @DBOS.workflow()
    async def hanging_workflow() -> str:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[str] = loop.create_future()
        loops.append(loop)
        # Expose the future only weakly so the test does not itself keep the
        # workflow task reachable.
        fut_refs.append(weakref.ref(fut))
        entered.set()
        try:
            # Suspend on a future rooted only in this frame, as application
            # code awaiting library internals can. Only the reference in
            # dbos._workflow_tasks keeps this task reachable.
            return await fut
        except BaseException as exc:
            interrupted.append(type(exc).__name__)
            raise

    DBOS.register_queue("gc_pin_queue")
    handle = DBOS.enqueue_workflow("gc_pin_queue", hanging_workflow)

    assert entered.wait(timeout=30)
    time.sleep(0.2)  # let the workflow suspend on its future

    # The running task must be pinned in the instance-level strong-reference set
    assert len(dbos._workflow_tasks) == 1

    gc.collect()
    time.sleep(0.2)

    # Unpinned, gc.collect() destroys the task: interrupted == ["GeneratorExit"]
    assert interrupted == []
    assert len(dbos._workflow_tasks) == 1

    # The workflow is still alive: unblock it and verify it completes.
    fut = fut_refs[0]()
    assert fut is not None, "workflow's pending future was garbage-collected"
    loops[0].call_soon_threadsafe(fut.set_result, "done")
    assert handle.get_result() == "done"  # type: ignore

    # Once the workflow completes, the done-callback must release the strong
    # reference so finished tasks are not leaked. The result is recorded
    # before the task finishes, so poll briefly for the callback to run.
    def check_task_released() -> None:
        assert not dbos._workflow_tasks

    retry_until_success(check_task_released, interval=0.1, max_attempts=50)


def test_enqueue_with_options(dbos: DBOS) -> None:
    @DBOS.workflow(name="with_options_target")
    def with_options_target(x: int, y: int = 0) -> int:
        return x + y

    DBOS.register_queue("with_options_queue")

    handle: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
        {"workflow_name": "with_options_target", "queue_name": "with_options_queue"},
        5,
        y=3,
    )
    assert handle.get_result() == 8

    status = handle.get_status()
    assert status.name == "with_options_target"
    assert status.queue_name == "with_options_queue"
    assert queue_entries_are_cleaned_up(dbos)


def test_enqueue_with_options_passthrough(dbos: DBOS, skip_with_sharding: None) -> None:
    @DBOS.workflow(name="with_options_passthrough_target")
    def with_options_passthrough_target(x: int) -> int:
        return x * 2

    DBOS.register_queue("with_options_passthrough_queue")

    wfid = str(uuid.uuid4())
    handle: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
        {
            "workflow_name": "with_options_passthrough_target",
            "queue_name": "with_options_passthrough_queue",
            "workflow_id": wfid,
            "app_version": GlobalParams.app_version,
            "deduplication_id": "dedup-key",
            "authenticated_user": "alice",
            "authenticated_roles": ["admin"],
        },
        21,
    )
    assert handle.get_workflow_id() == wfid
    assert handle.get_result() == 42

    status = handle.get_status()
    assert status.app_version == GlobalParams.app_version
    assert status.authenticated_user == "alice"
    assert status.authenticated_roles == ["admin"]

    # The deduplication ID is released once the first workflow completes.
    handle2: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
        {
            "workflow_name": "with_options_passthrough_target",
            "queue_name": "with_options_passthrough_queue",
            "deduplication_id": "dedup-key",
        },
        21,
    )
    assert handle2.get_result() == 42

    # Park a workflow to hold a deduplication ID for the collisions below.
    parked: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
        {
            "workflow_name": "with_options_passthrough_target",
            "queue_name": "with_options_passthrough_queue",
            "deduplication_id": "held-key",
            "delay_seconds": 3600,
            "workflow_timeout": 300,
        },
        21,
    )
    # An explicit timeout survives; it is not overwritten by the ambient deadline.
    assert parked.get_status().workflow_timeout_ms == 300000

    # Colliding with a held key outside a workflow raises directly.
    with pytest.raises(DBOSQueueDeduplicatedError):
        DBOS.enqueue_workflow_with_options(
            {
                "workflow_name": "with_options_passthrough_target",
                "queue_name": "with_options_passthrough_queue",
                "deduplication_id": "held-key",
            },
            21,
        )

    @DBOS.workflow()
    def with_options_dedup_parent() -> int:
        handle: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
            {
                "workflow_name": "with_options_passthrough_target",
                "queue_name": "with_options_passthrough_queue",
                "deduplication_id": "held-key",
            },
            21,
        )
        return handle.get_result()

    parent_id = str(uuid.uuid4())
    with SetWorkflowID(parent_id):
        with pytest.raises(DBOSQueueDeduplicatedError):
            with_options_dedup_parent()

    # The failed enqueue is checkpointed against the parent: an error, no child.
    steps = DBOS.list_workflow_steps(parent_id)
    assert len(steps) == 1
    assert steps[0]["error"] is not None
    assert steps[0]["child_workflow_id"] is None

    # Free the key BEFORE recovery, so a re-attempted enqueue would now succeed.
    # Only a replay of the checkpointed error can still raise here.
    DBOS.cancel_workflow(parked.get_workflow_id())
    set_workflow_status(dbos._sys_db, parent_id, "PENDING")
    recovered = [
        h for h in DBOS._recover_pending_workflows() if h.get_workflow_id() == parent_id
    ]
    assert len(recovered) == 1
    with pytest.raises(DBOSQueueDeduplicatedError):
        recovered[0].get_result()


def test_enqueue_with_options_unknown_workflow(dbos: DBOS) -> None:
    """A name this executor cannot resolve is enqueued without complaint: the
    point of the API is that the target is implemented elsewhere."""
    DBOS.register_queue("with_options_unknown_queue")

    handle: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
        {
            "workflow_name": "not_registered_anywhere",
            "queue_name": "with_options_unknown_queue",
            # Parks the row so no worker dequeues a name it cannot run.
            "delay_seconds": 3600,
        },
        1,
    )
    status = handle.get_status()
    assert status.status == WorkflowStatusString.DELAYED.value
    # The target may live in another executor, so the row is left unpinned.
    assert status.app_version is None
    DBOS.cancel_workflow(handle.get_workflow_id())


def test_enqueue_with_options_child(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    child_counter: int = 0

    @DBOS.workflow(name="with_options_child")
    def with_options_child(x: int) -> int:
        nonlocal child_counter
        child_counter += 1
        return x + 1

    @DBOS.workflow()
    def with_options_parent(x: int) -> int:
        # One options dict, enqueued twice: the caller's copy must not be mutated.
        options: EnqueueOptions = {
            "workflow_name": "with_options_child",
            "queue_name": "with_options_child_queue",
        }
        first: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(options, x)
        second: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
            options, x + 10
        )
        return first.get_result() + second.get_result()

    DBOS.register_queue("with_options_child_queue")

    wfid = str(uuid.uuid4())
    with SetWorkflowTimeout(300):
        with SetWorkflowID(wfid):
            assert with_options_parent(1) == 14
    assert child_counter == 2

    # Each child is recorded against the parent, with an ID from the parent's
    # function counter; the trailing steps are the two get_results.
    steps = DBOS.list_workflow_steps(wfid)
    assert len(steps) == 4
    assert steps[0]["function_name"] == "with_options_child"
    assert steps[0]["child_workflow_id"] == f"{wfid}-1"
    assert steps[1]["child_workflow_id"] == f"{wfid}-2"
    assert DBOS.retrieve_workflow(f"{wfid}-1").get_status().parent_workflow_id == wfid

    # The children inherit the parent's deadline instead of running unbounded.
    parent_deadline = (
        DBOS.retrieve_workflow(wfid).get_status().workflow_deadline_epoch_ms
    )
    assert parent_deadline is not None
    for child_id in (f"{wfid}-1", f"{wfid}-2"):
        child_status = DBOS.retrieve_workflow(child_id).get_status()
        assert child_status.workflow_deadline_epoch_ms == parent_deadline

    # On recovery the parent re-runs but returns the recorded children, not new ones.
    # A re-attempted enqueue silently re-inits the same child ID, so spy on init.
    initialized: List[str] = []
    real_init = dbos._sys_db.init_workflow
    real_init_child = dbos._sys_db.init_child_workflow

    def spying_init(status: Any, *args: Any, **kwargs: Any) -> Any:
        initialized.append(status["workflow_uuid"])
        return real_init(status, *args, **kwargs)

    def spying_init_child(status: Any, *args: Any, **kwargs: Any) -> Any:
        initialized.append(status["workflow_uuid"])
        return real_init_child(status, *args, **kwargs)

    monkeypatch.setattr(dbos._sys_db, "init_workflow", spying_init)
    monkeypatch.setattr(dbos._sys_db, "init_child_workflow", spying_init_child)
    set_workflow_status(dbos._sys_db, wfid, "PENDING")
    handles = DBOS._recover_pending_workflows()
    assert len(handles) == 1
    assert handles[0].get_result() == 14
    assert child_counter == 2
    assert f"{wfid}-1" not in initialized
    assert f"{wfid}-2" not in initialized


@pytest.mark.asyncio
async def test_enqueue_with_options_async(dbos: DBOS) -> None:
    @DBOS.workflow(name="with_options_async_child")
    async def with_options_async_child(x: int) -> int:
        return x + 1

    @DBOS.workflow()
    async def with_options_async_parent(x: int) -> int:
        handle: WorkflowHandleAsync[int] = (
            await DBOS.enqueue_workflow_with_options_async(
                {
                    "workflow_name": "with_options_async_child",
                    "queue_name": "with_options_async_queue",
                },
                x,
            )
        )
        return await handle.get_result()

    await DBOS.register_queue_async("with_options_async_queue")

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert await with_options_async_parent(1) == 2

    steps = await DBOS.list_workflow_steps_async(wfid)
    assert steps[0]["function_name"] == "with_options_async_child"
    assert steps[0]["child_workflow_id"] == f"{wfid}-1"


def test_enqueue_with_options_ambient_context(dbos: DBOS) -> None:
    @DBOS.workflow(name="with_options_ctx_target")
    def with_options_ctx_target(x: int) -> int:
        return x

    DBOS.register_queue("with_options_ctx_queue")

    # Ambient enqueue options apply here like they do to any other enqueue.
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with SetEnqueueOptions(app_version="ambient-version"):
            handle: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
                {
                    "workflow_name": "with_options_ctx_target",
                    "queue_name": "with_options_ctx_queue",
                },
                1,
            )
    assert handle.get_workflow_id() == wfid
    status = handle.get_status()
    assert status.app_version == "ambient-version"
    # No executor runs that version, so the workflow stays enqueued.
    assert status.status == WorkflowStatusString.ENQUEUED.value
    DBOS.cancel_workflow(wfid)

    # Ambient deduplication_id, priority and delay all reach the row. The
    # explicit None must count as unset, or it would defeat the fallback.
    ambient_opts: EnqueueOptions = {
        "workflow_name": "with_options_ctx_target",
        "queue_name": "with_options_ctx_queue",
    }
    ambient_opts["deduplication_id"] = None  # type: ignore[typeddict-item]
    # Sharding refuses deduplication.
    ambient_dedup = None if using_sharding() else "ambient-dedup"
    with SetEnqueueOptions(
        deduplication_id=ambient_dedup, priority=5, delay_seconds=3600
    ):
        ambient: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
            ambient_opts, 3
        )
    ambient_status = ambient.get_status()
    assert ambient_status.status == WorkflowStatusString.DELAYED.value
    assert ambient_status.deduplication_id == ambient_dedup
    assert ambient_status.priority == 5
    DBOS.cancel_workflow(ambient.get_workflow_id())

    # An ambient partition key reaches the row too, alongside an explicit deduplication ID.
    partitioned_opts: EnqueueOptions = {
        "workflow_name": "with_options_ctx_target",
        "queue_name": "with_options_ctx_queue",
    }
    partitioned_dedup = None if using_sharding() else "partitioned-dedup"
    if partitioned_dedup is not None:
        partitioned_opts["deduplication_id"] = partitioned_dedup
    with SetEnqueueOptions(queue_partition_key="tenant-1", delay_seconds=3600):
        partitioned: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
            partitioned_opts, 4
        )
    partitioned_status = partitioned.get_status()
    assert partitioned_status.queue_partition_key == "tenant-1"
    assert partitioned_status.deduplication_id == partitioned_dedup
    DBOS.cancel_workflow(partitioned.get_workflow_id())

    # Ambient authentication is inherited when the options do not set it.
    with DBOSContextSetAuth("bob", ["auditor"]):
        with SetEnqueueOptions(delay_seconds=3600):
            authed: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
                {
                    "workflow_name": "with_options_ctx_target",
                    "queue_name": "with_options_ctx_queue",
                },
                5,
            )
    authed_status = authed.get_status()
    assert authed_status.authenticated_user == "bob"
    assert authed_status.authenticated_roles == ["auditor"]
    DBOS.cancel_workflow(authed.get_workflow_id())

    # Options attributes merge with ambient ones rather than replacing them.
    with SetWorkflowAttributes({"ambient": "a"}):
        with SetEnqueueOptions(delay_seconds=3600):
            merged: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
                {
                    "workflow_name": "with_options_ctx_target",
                    "queue_name": "with_options_ctx_queue",
                    "attributes": {"explicit": "b"},
                },
                6,
            )
    assert merged.get_status().attributes == {"ambient": "a", "explicit": "b"}
    DBOS.cancel_workflow(merged.get_workflow_id())

    # An explicit option still wins over the ambient one.
    with SetEnqueueOptions(app_version="ambient-version"):
        explicit: WorkflowHandle[int] = DBOS.enqueue_workflow_with_options(
            {
                "workflow_name": "with_options_ctx_target",
                "queue_name": "with_options_ctx_queue",
                "app_version": GlobalParams.app_version,
            },
            2,
        )
    assert explicit.get_result() == 2


def test_queue_backs_off_once_per_poll_across_scopes() -> None:
    """Serialization conflicts in several dequeue scopes double the polling interval
    once per poll, so one contended shard key cannot throttle the others."""
    stop = threading.Event()
    warnings: List[str] = []

    polls: List[int] = []

    class ConflictingSysDb:
        sharded = True
        queue_woken_at: Dict[str, float] = {}

        def dequeue_scopes(self, queue_name: str) -> List[Optional[str]]:
            # One full poll over three conflicting scopes, then stop.
            polls.append(1)
            if len(polls) > 1:
                stop.set()
                return []
            return ["a", "b", "c"]

        def _is_latest_version(self, app_version: str) -> bool:
            return True

        def start_queued_workflows(self, *args: Any, **kwargs: Any) -> Any:
            raise DBAPIError("SELECT 1", {}, Exception("could not serialize access"))

        def is_lock_conflict(self, error: DBAPIError) -> bool:
            return False

        def is_serialization_conflict(self, error: DBAPIError) -> bool:
            return True

    fake_dbos: Any = types.SimpleNamespace(
        _sys_db=ConflictingSysDb(),
        _active_workflows_set=types.SimpleNamespace(count_for_queue=lambda name: 0),
        _queue_local_wakes=set(),
        logger=types.SimpleNamespace(warning=warnings.append, debug=lambda msg: None),
    )
    fake_queue: Any = types.SimpleNamespace(
        name="contended",
        _polling_interval_sec=0.01,
        database_backed_queue=False,
        _has_partition_limits=lambda: False,
        _worker_concurrency=None,
        _partition_worker_concurrency=None,
    )
    worker = threading.Thread(
        target=queue_worker_thread, args=(stop, fake_dbos, fake_queue), daemon=True
    )
    worker.start()
    worker.join(timeout=10)
    assert not worker.is_alive()
    assert warnings == [
        "Contention detected in queue thread for contended. "
        "Increasing polling interval to 0.02."
    ]


def test_queue_stops_visiting_scopes_once_the_worker_is_full() -> None:
    """A poll stops claiming from further dequeue scopes once this worker's
    concurrency is used up, instead of trying every remaining shard key."""
    stop = threading.Event()
    polls: List[int] = []
    claimed_scopes: List[Optional[str]] = []

    class ClaimingSysDb:
        sharded = True
        queue_woken_at: Dict[str, float] = {}

        def dequeue_scopes(self, queue_name: str) -> List[Optional[str]]:
            polls.append(1)
            if len(polls) > 1:
                stop.set()
                return []
            return ["a", "b", "c", "d"]

        def _is_latest_version(self, app_version: str) -> bool:
            return True

        def start_queued_workflows(self, *args: Any, **kwargs: Any) -> Any:
            # Each scope yields one workflow; their statuses are never found.
            claimed_scopes.append(scoped_shard_key())
            return [f"wf-{len(claimed_scopes)}"], None

        def get_workflow_statuses(self, workflow_ids: List[str]) -> List[Any]:
            return []

        def get_workflow_status(self, workflow_id: str) -> None:
            return None

    fake_dbos: Any = types.SimpleNamespace(
        _sys_db=ClaimingSysDb(),
        _active_workflows_set=types.SimpleNamespace(count_for_queue=lambda name: 0),
        _queue_local_wakes=set(),
        logger=types.SimpleNamespace(
            warning=lambda msg: None, debug=lambda msg: None, error=lambda msg: None
        ),
    )
    fake_queue: Any = types.SimpleNamespace(
        name="full",
        _polling_interval_sec=0.01,
        database_backed_queue=False,
        _has_partition_limits=lambda: False,
        _worker_concurrency=2,
        _partition_worker_concurrency=None,
    )
    worker = threading.Thread(
        target=queue_worker_thread, args=(stop, fake_dbos, fake_queue), daemon=True
    )
    worker.start()
    worker.join(timeout=10)
    assert not worker.is_alive()
    assert len(claimed_scopes) == 2
    assert len(set(claimed_scopes)) == 2


def test_wake_queue(dbos: DBOS, skip_with_sharding: None) -> None:
    @DBOS.workflow()
    def queued(x: int) -> int:
        return x

    @DBOS.workflow()
    def waker(x: int) -> int:
        handle = DBOS.enqueue_workflow("sleepy", queued, x)
        DBOS.wake_queue("sleepy")
        return handle.get_result()

    # Only a wake can dequeue from this queue during the test.
    DBOS.register_queue("sleepy", polling_interval_sec=3600)
    for x in range(3):
        handle = DBOS.enqueue_workflow("sleepy", queued, x)
        assert handle.get_status().status == WorkflowStatusString.ENQUEUED.value
        DBOS.wake_queue("sleepy")
        assert result_within_30s(handle) == x

    # From a workflow, a wake is not a step.
    parent = DBOS.start_workflow(waker, 7)
    assert result_within_30s(parent) == 7
    steps = DBOS.list_workflow_steps(parent.workflow_id)
    assert [step["function_name"] for step in steps] == [
        queued.__qualname__,
        "DBOS.getResult",
    ]

    # A worker waiting out its interval still stops at once.
    start = time.time()
    DBOS.destroy(destroy_registry=True)
    assert time.time() - start < 8


def test_wakes_during_a_poll_cause_one_more(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    @DBOS.workflow()
    def queued() -> str:
        return "ran"

    class RecordingEvent(threading.Event):
        """Records whether it was already set as each wait began."""

        def __init__(self) -> None:
            super().__init__()
            self.set_at_wait: List[bool] = []

        def wait(self, timeout: Optional[float] = None) -> bool:
            self.set_at_wait.append(self.is_set())
            return super().wait(timeout)

    polls = 0
    polled, resume = threading.Event(), threading.Event()
    real_poll = dbos._sys_db.poll_queue

    def slow_poll(queue: Queue, *args: Any, **kwargs: Any) -> Any:
        nonlocal polls
        result = real_poll(queue, *args, **kwargs)
        if queue.name == "sleepy":
            polls += 1
            if polls == 1:
                # This poll has read the queue, and found it empty.
                polled.set()
                assert resume.wait(30)
        return result

    monkeypatch.setattr(dbos._sys_db, "poll_queue", slow_poll)
    # The worker started for the queue takes this event.
    wake_event = RecordingEvent()
    dbos._queue_wake_events["sleepy"] = wake_event
    DBOS.register_queue("sleepy", polling_interval_sec=3600)
    DBOS.wake_queue("sleepy")
    try:
        assert polled.wait(30)
        handle = DBOS.enqueue_workflow("sleepy", queued)
        for _ in range(10):
            DBOS.wake_queue("sleepy")
    finally:
        resume.set()
    assert result_within_30s(handle) == "ran"

    # After the second poll the worker waits again, with no wake left to end that wait.
    def waiting_again() -> None:
        assert len(wake_event.set_at_wait) >= 3

    retry_until_success(waiting_again, interval=0.05, max_attempts=200)
    assert wake_event.set_at_wait[1:] == [True, False]
    assert polls == 2


def notify_queue_wake(dbos: DBOS, name: str, schema: Optional[str] = None) -> None:
    """Send a queue wake as another process's broadcast would."""
    payload = json.dumps({"schema": schema or dbos._sys_db.schema, "queue": name})
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.text("SELECT pg_notify('dbos_queues_channel', :payload)"),
            {"payload": payload},
        )


def record_heard_wakes(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, forward: bool = True
) -> List[str]:
    """Record the name of each queue wake this process hears from the database, and pass it on unless told not to."""
    heard: List[str] = []
    listener = dbos._sys_db.queue_wake_listener
    assert listener is not None

    def recording_listener(name: str) -> None:
        if forward:
            listener(name)
        heard.append(name)

    monkeypatch.setattr(dbos._sys_db, "queue_wake_listener", recording_listener)
    wait_for_listener(cast(PostgresSystemDatabase, dbos._sys_db))
    return heard


def hear_everything_sent(heard: List[str]) -> None:
    """Return once every wake this process sent so far has been heard: two broadcasts in turn, so the second goes out
    in a later batch than any sent before the first."""
    for _ in range(2):
        marker = f"marker-{uuid.uuid4()}"
        DBOS.wake_queue(marker, all_executors=True)
        retry_until_success(
            lambda: heard.index(marker), interval=0.01, max_attempts=3000
        )


class CountingEvent(threading.Event):
    """A wake event that counts how often it's set."""

    def __init__(self) -> None:
        super().__init__()
        self.sets = 0

    def set(self) -> None:
        self.sets += 1
        super().set()


class WatchedEvent(threading.Event):
    """A wake event that tells whether its worker is waiting on it."""

    def __init__(self) -> None:
        super().__init__()
        self.waiting = False

    def wait(self, timeout: Optional[float] = None) -> bool:
        self.waiting = True
        try:
            return super().wait(timeout)
        finally:
            self.waiting = False


class FakeClock:
    """A module's `time`, with a monotonic clock the test sets."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


class ShiftedClock:
    """A module's `time`, whose monotonic clock runs ahead of the real one by what the test adds, so timers still run."""

    def __init__(self) -> None:
        self.ahead = 0.0

    def monotonic(self) -> float:
        return time.monotonic() + self.ahead

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


class EdgeRandom:
    """A module's `random`, whose uniform always draws the lowest or the highest value."""

    def __init__(self, highest: bool) -> None:
        self.highest = highest

    def uniform(self, a: float, b: float) -> float:
        return b if self.highest else a

    def __getattr__(self, name: str) -> Any:
        return getattr(random, name)


def test_wake_queue_on_all_executors_wakes_this_process(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    @DBOS.workflow()
    def queued(x: int) -> int:
        return x

    # Not through its own wake heard back from the database.
    monkeypatch.setattr(dbos._sys_db, "queue_wake_listener", None)
    # Only a wake can dequeue from this queue during the test.
    DBOS.register_queue("sleepy", polling_interval_sec=3600)
    retry_until_success(
        lambda: dbos._queue_wake_events["sleepy"], interval=0.05, max_attempts=200
    )
    handle = DBOS.enqueue_workflow("sleepy", queued, 1)
    DBOS.wake_queue("sleepy", all_executors=True)
    assert result_within_30s(handle) == 1

    # The next wake is held back, so the queue polls often meanwhile, though its own wake never came back.
    handle = DBOS.enqueue_workflow("sleepy", queued, 2)
    DBOS.wake_queue("sleepy", all_executors=True)
    assert result_within_30s(handle) == 2


def test_a_wake_from_another_process_polls_the_queue(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    @DBOS.workflow()
    def queued(x: int) -> int:
        return x

    heard = record_heard_wakes(dbos, monkeypatch)
    DBOS.register_queue("sleepy", polling_interval_sec=3600)
    retry_until_success(
        lambda: dbos._queue_wake_events["sleepy"], interval=0.05, max_attempts=200
    )
    handle = DBOS.enqueue_workflow("sleepy", queued, 1)
    notify_queue_wake(dbos, "sleepy")
    assert result_within_30s(handle) == 1

    # A wake for a queue in another system schema on this database isn't heard.
    notify_queue_wake(dbos, "sleepy", schema="elsewhere")
    notify_queue_wake(dbos, "marker")
    retry_until_success(lambda: heard.index("marker"), interval=0.01, max_attempts=3000)
    assert heard == ["sleepy", "marker"]
    # One for a queue this process has no worker for wakes nothing here.
    assert "marker" not in dbos._queue_wake_events


@pytest.mark.parametrize("case", ["local-first", "heard-first", "interval-lowered"])
def test_an_enqueue_whose_wake_was_held_back_is_polled_soon(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    """After a queue's wake, processes send no other for up to two seconds, so the queue must poll often meanwhile.
    That holds when this process wakes it too, in either order, and after its interval was lowered while it ran.
    """

    @DBOS.workflow()
    def queued(x: int) -> int:
        return x

    # The shortest jitter, and a wake's first poll as soon as allowed.
    monkeypatch.setattr("dbos._queue.random", EdgeRandom(highest=False))
    heard = record_heard_wakes(dbos, monkeypatch)
    polls = 0
    held = True
    polling, release = threading.Event(), threading.Event()
    real_poll = dbos._sys_db.poll_queue

    def gated_poll(queue: Queue, *args: Any, **kwargs: Any) -> Any:
        nonlocal polls
        if queue.name == "sleepy" and held:
            polling.set()
            assert release.wait(30)
        result = real_poll(queue, *args, **kwargs)
        if queue.name == "sleepy":
            polls += 1
        return result

    monkeypatch.setattr(dbos._sys_db, "poll_queue", gated_poll)
    queue = DBOS.register_queue("sleepy", polling_interval_sec=3600)
    retry_until_success(
        lambda: dbos._queue_wake_events["sleepy"], interval=0.05, max_attempts=200
    )
    if case == "interval-lowered":
        # The worker still waits out the old interval, decaying toward the new one.
        queue.set_polling_interval_sec(60)

    # Hold a poll, and wake the queue both from another process and from this one meanwhile.
    DBOS.wake_queue("sleepy")
    assert polling.wait(30)
    for wake in ("local", "peer") if case == "local-first" else ("peer", "local"):
        if wake == "local":
            DBOS.wake_queue("sleepy")
        else:
            notify_queue_wake(dbos, "sleepy")
            retry_until_success(
                lambda: heard.index("sleepy"), interval=0.01, max_attempts=3000
            )
    held = False
    release.set()

    # The local wake polls once more at once. An enqueue after that whose wake was held back still runs.
    retry_until_success(lambda: polls >= 2 or 1 / 0, interval=0.01, max_attempts=3000)
    handle = DBOS.enqueue_workflow("sleepy", queued, 1)
    assert result_within_30s(handle) == 1


def test_wake_queue_on_all_executors_from_a_process_not_listening(
    config: DBOSConfig,
    monkeypatch: pytest.MonkeyPatch,
    cleanup_test_databases: None,
    skip_with_sharding: None,
) -> None:
    DBOS.destroy(destroy_registry=True)
    dbos = DBOS(config=config)
    DBOS.listen_queues(["heard"])
    try:
        DBOS.launch()
        heard = [] if using_sqlite() else record_heard_wakes(dbos, monkeypatch)
        DBOS.wake_queue("unheard", all_executors=True)
        with pytest.raises(DBOSException, match="does not listen to queue unheard"):
            DBOS.wake_queue("unheard")
        if not using_sqlite():
            # It still went out, so other processes poll the queue.
            retry_until_success(
                lambda: heard.index("unheard"), interval=0.05, max_attempts=200
            )
    finally:
        DBOS.destroy(destroy_registry=True)


def test_queue_wakes_skip_the_notification_coalescing_wait(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    sys_db = cast(PostgresSystemDatabase, dbos._sys_db)
    heard = record_heard_wakes(dbos, monkeypatch)
    monkeypatch.setattr(sys_db, "_notification_coalesce_sec", 60.0)
    DBOS.wake_queue("prompt", all_executors=True)
    retry_until_success(lambda: heard.index("prompt"), interval=0.01, max_attempts=500)


def test_queue_wake_broadcasts_are_paced(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    sys_db = cast(PostgresSystemDatabase, dbos._sys_db)
    clock = ShiftedClock()
    monkeypatch.setattr("dbos._sys_db_postgres.time", clock)
    # A wake holds the queue's next one for the shortest time, one interval, made long so the test has slack.
    monkeypatch.setattr("dbos._sys_db_postgres.random", EdgeRandom(highest=False))
    monkeypatch.setattr(sys_db, "_queue_wake_min_interval_sec", 30.0)
    # Only the hold from sending, not from hearing it back.
    monkeypatch.setattr(sys_db, "_queue_wake_received", lambda name: None)
    heard = record_heard_wakes(dbos, monkeypatch, forward=False)
    # Stands in for the queue's worker, counting this process's own wakes of it.
    local_wakes = CountingEvent()
    dbos._queue_wake_events["hot"] = local_wakes

    # A wake goes out at once, and wakes this process too; calls while it holds the next do neither.
    # Each queue is paced on its own.
    DBOS.wake_queue("hot", all_executors=True)
    assert local_wakes.sets == 1
    hear_everything_sent(heard)
    for _ in range(100):
        DBOS.wake_queue("hot", all_executors=True)
    assert local_wakes.sets == 1
    hear_everything_sent(heard)
    assert heard.count("hot") == 1

    clock.ahead += sys_db._queue_wake_min_interval_sec
    DBOS.wake_queue("hot", all_executors=True)
    assert local_wakes.sets == 2
    hear_everything_sent(heard)
    assert heard.count("hot") == 2


def test_hearing_a_wake_holds_back_this_process_s_next(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    sys_db = cast(PostgresSystemDatabase, dbos._sys_db)
    clock = ShiftedClock()
    monkeypatch.setattr("dbos._sys_db_postgres.time", clock)
    # The hold is its longest, two intervals, made long so the test has slack.
    monkeypatch.setattr("dbos._sys_db_postgres.random", EdgeRandom(highest=True))
    monkeypatch.setattr(sys_db, "_queue_wake_min_interval_sec", 30.0)
    heard = record_heard_wakes(dbos, monkeypatch)

    # As if another process's wake were heard.
    sys_db._queue_wake_received("hot")
    clock.ahead += sys_db._queue_wake_min_interval_sec
    DBOS.wake_queue("hot", all_executors=True)
    hear_everything_sent(heard)
    assert "hot" not in heard

    clock.ahead += sys_db._queue_wake_min_interval_sec
    DBOS.wake_queue("hot", all_executors=True)
    hear_everything_sent(heard)
    assert heard.count("hot") == 1


def test_queue_wakes_heard_are_paced(
    dbos: DBOS,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sqlite: None,
    skip_with_sharding: None,
) -> None:
    clock = FakeClock()
    monkeypatch.setattr("dbos._queue.time", clock)
    monkeypatch.setattr("dbos._sys_db_postgres.time", clock)
    monkeypatch.setattr("dbos._queue.random", EdgeRandom(highest=True))
    # A default interval far longer than the test, so only a wake or the clock can cause a poll.
    monkeypatch.setattr("dbos._queue.DEFAULT_QUEUE_POLLING_INTERVAL_SEC", 300.0)
    polls: List[float] = []
    real_poll = dbos._sys_db.poll_queue

    def counting_poll(queue: Queue, *args: Any, **kwargs: Any) -> Any:
        if queue.name == "sleepy":
            polls.append(clock.now)
        return real_poll(queue, *args, **kwargs)

    monkeypatch.setattr(dbos._sys_db, "poll_queue", counting_poll)
    heard = record_heard_wakes(dbos, monkeypatch)
    # The worker started for the queue takes this event.
    wake_event = WatchedEvent()
    dbos._queue_wake_events["sleepy"] = wake_event
    DBOS.register_queue("sleepy", polling_interval_sec=3600)

    def hear(count: int) -> None:
        """Wait until the worker has heard this many wakes and waits again."""
        retry_until_success(
            lambda: (
                heard.count("sleepy") == count
                and wake_event.waiting
                and not wake_event.is_set()
            )
            or 1 / 0,
            interval=0.01,
            max_attempts=3000,
        )

    retry_until_success(
        lambda: wake_event.waiting or 1 / 0, interval=0.05, max_attempts=200
    )

    # A quiet queue polls on a wake heard at a random point in the default interval (300 s here, and the latest
    # point), however many wakes are heard meanwhile.
    for _ in range(100):
        notify_queue_wake(dbos, "sleepy")
    hear(100)
    clock.now += 300.1
    notify_queue_wake(dbos, "sleepy")
    retry_until_success(lambda: polls[0], interval=0.05, max_attempts=200)

    # Then it polls at about the default interval, however many wakes are heard meanwhile. The jitter is wide (450 s at
    # most here), so workers a wake sent polling together spread out.
    for _ in range(100):
        notify_queue_wake(dbos, "sleepy")
    hear(201)
    clock.now += 400.0
    notify_queue_wake(dbos, "sleepy")
    hear(202)
    assert len(polls) == 1
    clock.now += 50.0
    notify_queue_wake(dbos, "sleepy")
    retry_until_success(lambda: polls[1], interval=0.05, max_attempts=200)

    # This process's own wake polls at once.
    hear(203)
    clock.now += 300.0
    DBOS.wake_queue("sleepy")
    retry_until_success(lambda: polls[2], interval=0.05, max_attempts=200)

    # Quiet again, the queue polls on a wake heard at a random point in the default interval.
    retry_until_success(
        lambda: wake_event.waiting or 1 / 0, interval=0.01, max_attempts=3000
    )
    notify_queue_wake(dbos, "sleepy")
    hear(204)
    clock.now += 300.0
    notify_queue_wake(dbos, "sleepy")
    retry_until_success(lambda: polls[3], interval=0.05, max_attempts=200)
    assert polls == [1300.1, 1750.1, 2050.1, 2350.1]


def test_wake_queue_requires_a_listening_process(
    config: DBOSConfig, cleanup_test_databases: None, skip_with_sharding: None
) -> None:
    DBOS.destroy(destroy_registry=True)
    DBOS(config=config)
    DBOS.listen_queues(["heard"])
    with pytest.raises(DBOSException, match="before DBOS is launched"):
        DBOS.wake_queue("heard")
    try:
        DBOS.launch()
        DBOS.wake_queue("heard")
        with pytest.raises(DBOSException, match="does not listen to queue unheard"):
            DBOS.wake_queue("unheard")
    finally:
        DBOS.destroy(destroy_registry=True)


def test_wake_queue_refused_when_sharded(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(dbos._sys_db, "sharded", True)
    with pytest.raises(DBOSException, match="not supported on a sharded"):
        DBOS.wake_queue("any")
    assert dbos._queue_wake_events.get("any") is None


def test_destroy_wakes_queue_workers_without_the_queue_manager(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    DBOS.register_queue("sleepy", polling_interval_sec=3600)

    def sleepy_worker() -> threading.Thread:
        return next(t for t in threading.enumerate() if t.name == "queue-worker-sleepy")

    worker = retry_until_success(sleepy_worker, interval=0.05, max_attempts=200)

    # The queue manager stuck listing queues, as in a database outage.
    listing, unstick = threading.Event(), threading.Event()

    def stuck_list_queues(*args: Any, **kwargs: Any) -> List[Queue]:
        listing.set()
        unstick.wait(30)
        return []

    monkeypatch.setattr(dbos._sys_db, "list_queues", stuck_list_queues)
    assert listing.wait(30)
    destroyer = threading.Thread(target=DBOS.destroy)
    destroyer.start()
    try:
        worker.join(timeout=5)
        assert not worker.is_alive()
    finally:
        unstick.set()
        destroyer.join(timeout=30)

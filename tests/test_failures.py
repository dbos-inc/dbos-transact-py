import asyncio
import threading
import time
import uuid
from types import SimpleNamespace
from typing import Any, Generator, cast

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import DBAPIError, InvalidRequestError, OperationalError

from dbos import DBOS, SetWorkflowID
from dbos import _outcome as dbos_outcome
from dbos._client import DBOSClient
from dbos._context import DBOSContext, _set_local_dbos_context, get_local_dbos_context
from dbos._dbos import WorkflowHandle
from dbos._dbos_config import DBOSConfig
from dbos._error import (
    DBOSAwaitedWorkflowCancelledError,
    DBOSAwaitedWorkflowMaxRecoveryAttemptsExceeded,
    DBOSException,
    DBOSMaxStepRetriesExceeded,
    DBOSNotAuthorizedError,
    DBOSQueueDeduplicatedError,
    DBOSStepTimeoutError,
    DBOSUnexpectedStepError,
    DBOSWorkflowConflictIDError,
)
from dbos._registrations import DEFAULT_MAX_RECOVERY_ATTEMPTS
from dbos._schemas.system_database import SystemSchema
from dbos._serialization import DefaultSerializer, safe_deserialize
from dbos._sys_db import WorkflowStatusString
from dbos._sys_db_postgres import PostgresSystemDatabase

from .conftest import (
    queue_entries_are_cleaned_up,
    reexecute_workflow_by_id,
    retry_until_success,
    set_workflow_status,
    using_pg8000,
    writing_as_owner,
)


def test_notification_errors(
    dbos: DBOS, skip_with_sqlite: None, skip_with_sharding: None
) -> None:
    @DBOS.workflow()
    def test_send_workflow(dest_uuid: str, topic: str) -> str:
        DBOS.send(dest_uuid, "test1")
        DBOS.send(dest_uuid, "test2", topic=topic)
        DBOS.send(dest_uuid, "test3")
        return dest_uuid

    @DBOS.workflow()
    def test_recv_workflow(topic: str) -> str:
        msg1 = DBOS.recv(topic, timeout_seconds=10)
        msg2 = DBOS.recv(timeout_seconds=10)
        msg3 = DBOS.recv(timeout_seconds=10)
        return "-".join([str(msg1), str(msg2), str(msg3)])

    # Crash the notification connection and make sure send/recv works on time.
    system_database = cast(PostgresSystemDatabase, dbos._sys_db)
    while system_database.notification_conn is None:
        time.sleep(1)
    system_database._cleanup_connections()

    # Wait for the connection to re-establish
    time.sleep(3)

    dest_uuid = str("sruuid1")
    with SetWorkflowID(dest_uuid):
        handle = dbos.start_workflow(test_recv_workflow, "testtopic")
        assert handle.get_workflow_id() == dest_uuid

    send_uuid = str("sruuid2")
    with SetWorkflowID(send_uuid):
        res = test_send_workflow(handle.get_workflow_id(), "testtopic")
        assert res == dest_uuid

    begin_time = time.time()
    assert handle.get_result() == "test2-test1-test3"
    duration = time.time() - begin_time
    assert duration < 3.0


def test_dead_letter_queue(dbos: DBOS) -> None:
    event = threading.Event()
    max_recovery_attempts = 3
    recovery_count = 0

    @DBOS.workflow(max_recovery_attempts=max_recovery_attempts)
    def dead_letter_workflow() -> None:
        nonlocal recovery_count
        recovery_count += 1

    # Start a workflow that we will restart
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.start_workflow(dead_letter_workflow)
    handle.get_result()

    # Attempt to recover the blocked workflow the maximum number of times
    for i in range(max_recovery_attempts):
        set_workflow_status(dbos._sys_db, wfid, "PENDING")
        handles = DBOS._recover_pending_workflows()
        # Select our workflow rather than trusting ordering: recovery returns a
        # polling handle for every pending row, and get_result() on the wrong one
        # polls forever, turning a failure into a suite-level timeout.
        recovered = [h for h in handles if h.workflow_id == wfid]
        assert len(recovered) == 1
        recovered[0].get_result()
        assert recovery_count == i + 2

    # Verify an additional attempt puts the workflow in the DLQ status.
    completed_before_dlq = handle.get_status().completed_at
    assert completed_before_dlq is not None
    set_workflow_status(dbos._sys_db, wfid, "PENDING")
    DBOS._recover_pending_workflows()

    # Recovery re-enqueues, so the DLQ transition happens when the queue dequeues the workflow.
    def check_dlq() -> None:
        assert (
            handle.get_status().status
            == WorkflowStatusString.MAX_RECOVERY_ATTEMPTS_EXCEEDED.value
        )

    retry_until_success(check_dlq)
    # Terminal like ERROR/CANCELLED, so the DLQ write stamps its own completion time.
    dlq_completed_at = handle.get_status().completed_at
    assert dlq_completed_at is not None and dlq_completed_at >= completed_before_dlq
    # A direct call does not re-run the body; it awaits the row and surfaces its terminal status.
    with pytest.raises(Exception) as exc_info:
        with SetWorkflowID(wfid):
            dead_letter_workflow()
    assert exc_info.errisinstance(DBOSAwaitedWorkflowMaxRecoveryAttemptsExceeded)

    # Resume the workflow. Verify it can recover again without error.
    resumed_handle = dbos.resume_workflow(wfid)
    DBOS._recover_pending_workflows()

    # Complete the resumed workflow
    event.set()
    assert handle.get_result() == resumed_handle.get_result() == None
    assert handle.get_status().status == WorkflowStatusString.SUCCESS.value

    # Verify that retries of a completed workflow do not raise the DLQ exception
    for _ in range(max_recovery_attempts * 2):
        with SetWorkflowID(wfid):
            dead_letter_workflow()

    @DBOS.workflow(max_recovery_attempts=None)
    def infinite_dead_letter_workflow() -> None:
        return

    # Verify that a workflow with max_recovery_attempts=None is retried infinitely.
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = DBOS.start_workflow(infinite_dead_letter_workflow)
        handle.get_result

    # Attempt to recover the blocked workflow the maximum number of times
    for i in range(DEFAULT_MAX_RECOVERY_ATTEMPTS * 2):
        handles = DBOS._recover_pending_workflows()
        for handle in handles:
            assert handle.get_result() == None


def test_nondeterministic_workflow(dbos: DBOS) -> None:
    flag = True

    @DBOS.step()
    def step_one() -> None:
        return

    @DBOS.step()
    def step_two() -> None:
        return

    @DBOS.workflow()
    def non_deterministic_workflow() -> None:
        if flag:
            step_one()
        else:
            step_two()

    # Start the workflow. It will complete step_one then wait.
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        non_deterministic_workflow()

    # To simulate nondeterminism, set the flag then restart the workflow w/ fork;
    flag = False
    handle_two = DBOS.fork_workflow(wfid, 2)

    # Due to the nondeterminism, the workflow should encounter an unexpected step.
    with pytest.raises(DBOSUnexpectedStepError) as exc_info:
        handle_two.get_result()


def test_step_retries(dbos: DBOS) -> None:
    step_counter = 0

    DBOS.register_queue("test-queue")
    max_attempts = 2

    @DBOS.step(retries_allowed=True, interval_seconds=0, max_attempts=max_attempts)
    def failing_step() -> None:
        nonlocal step_counter
        step_counter += 1
        raise Exception("fail")

    @DBOS.workflow()
    def failing_workflow() -> None:
        failing_step()

    @DBOS.workflow()
    def enqueue_failing_step() -> None:
        DBOS.enqueue_workflow("test-queue", failing_step).get_result()

    error_message = f"Step {failing_step.__qualname__} has exceeded its maximum of {max_attempts} retries"

    # Test calling the step directly
    with pytest.raises(Exception) as excinfo:
        failing_step()

    # Test calling the workflow
    step_counter = 0
    with pytest.raises(DBOSMaxStepRetriesExceeded) as excinfo:
        failing_workflow()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts
    assert len(excinfo.value.errors) == max_attempts
    for error in excinfo.value.errors:
        assert isinstance(error, Exception)
        assert error
        assert "fail" in str(error)

    # Test enqueueing the step
    step_counter = 0
    handle = DBOS.enqueue_workflow("test-queue", failing_step)
    with pytest.raises(DBOSMaxStepRetriesExceeded) as excinfo:
        handle.get_result()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts

    # Test enqueuing the workflow
    step_counter = 0
    handle = DBOS.enqueue_workflow("test-queue", failing_workflow)
    with pytest.raises(DBOSMaxStepRetriesExceeded) as excinfo:
        handle.get_result()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts

    # Test enqueuing the step from a workflow
    step_counter = 0
    with pytest.raises(DBOSMaxStepRetriesExceeded) as excinfo:
        enqueue_failing_step()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts

    assert queue_entries_are_cleaned_up(dbos)


def test_step_retries_no_final_sleep(dbos: DBOS) -> None:
    # Regression test for #667: the retry loop must not sleep after the
    # final failed attempt — otherwise DBOSMaxStepRetriesExceeded is delayed
    # by a full backoff interval for nothing.
    max_attempts = 3
    interval_seconds = 1.0
    backoff_rate = 2.0
    # Useful backoffs total interval * (1 + backoff_rate) = 3.0s; a wasted
    # final sleep would add another backoff_rate**(max_attempts-1) = 4.0s.
    expected_max_seconds = 5.0
    step_counter = 0

    @DBOS.step(
        retries_allowed=True,
        interval_seconds=interval_seconds,
        backoff_rate=backoff_rate,
        max_attempts=max_attempts,
    )
    def failing_step() -> None:
        nonlocal step_counter
        step_counter += 1
        raise Exception("fail")

    @DBOS.workflow()
    def failing_workflow() -> None:
        failing_step()

    start = time.monotonic()
    with pytest.raises(DBOSMaxStepRetriesExceeded):
        failing_workflow()
    elapsed = time.monotonic() - start
    assert step_counter == max_attempts
    assert elapsed < expected_max_seconds, (
        f"Retry loop took {elapsed:.2f}s; expected < {expected_max_seconds}s "
        "(a wasted final sleep would push this past 7s)"
    )


@pytest.mark.asyncio
async def test_step_retries_no_final_sleep_async(dbos: DBOS) -> None:
    # Async variant of the #667 regression test (covers Pending._retry).
    max_attempts = 3
    interval_seconds = 1.0
    backoff_rate = 2.0
    expected_max_seconds = 5.0
    step_counter = 0

    @DBOS.step(
        retries_allowed=True,
        interval_seconds=interval_seconds,
        backoff_rate=backoff_rate,
        max_attempts=max_attempts,
    )
    async def failing_step_async() -> None:
        nonlocal step_counter
        step_counter += 1
        raise Exception("fail")

    @DBOS.workflow()
    async def failing_workflow_async() -> None:
        await failing_step_async()

    start = time.monotonic()
    with pytest.raises(DBOSMaxStepRetriesExceeded):
        await failing_workflow_async()
    elapsed = time.monotonic() - start
    assert step_counter == max_attempts
    assert elapsed < expected_max_seconds, (
        f"Retry loop took {elapsed:.2f}s; expected < {expected_max_seconds}s "
        "(a wasted final sleep would push this past 7s)"
    )


class ShouldRetryFatalError(Exception):
    pass


class ShouldRetryRetryableError(Exception):
    pass


def test_step_backoff_past_float_range_keeps_retrying(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The delay reaches the one-hour cap after about a dozen attempts, but
    # backoff_rate**attempt still grows: at attempt 1024 with a rate of 2.0
    # it passes the largest float. The step must keep retrying at the cap
    # and end with DBOSMaxStepRetriesExceeded, not OverflowError.
    max_attempts = 1030
    sleeps: list[float] = []

    async def no_async_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    # Swap only _outcome's module references (copies with sleep overridden) so
    # just the step retry loop skips its sleeps. Patching time.sleep itself
    # would also hit DBOS background threads and DB retries.
    monkeypatch.setattr(
        dbos_outcome, "time", SimpleNamespace(**{**vars(time), "sleep": sleeps.append})
    )
    monkeypatch.setattr(
        dbos_outcome,
        "asyncio",
        SimpleNamespace(**{**vars(asyncio), "sleep": no_async_sleep}),
    )
    calls = 0

    @DBOS.step(retries_allowed=True, max_attempts=max_attempts, backoff_rate=2.0)
    def flaky() -> None:
        nonlocal calls
        calls += 1
        raise ValueError("still down")

    @DBOS.step(retries_allowed=True, max_attempts=max_attempts, backoff_rate=2.0)
    async def flaky_async() -> None:
        nonlocal calls
        calls += 1
        raise ValueError("still down")

    @DBOS.workflow()
    def wf() -> None:
        flaky()

    @DBOS.workflow()
    async def wf_async() -> None:
        await flaky_async()

    # One sleep between each pair of attempts: 1s, 2s, 4s, ... then the cap.
    # Python ints don't overflow, so 2**i is safe to compute here.
    expected_sleeps = [min(2**i, 3600) for i in range(max_attempts - 1)]

    with pytest.raises(DBOSMaxStepRetriesExceeded):
        wf()
    assert calls == max_attempts and sleeps == expected_sleeps

    calls, sleeps[:] = 0, []
    with pytest.raises(DBOSMaxStepRetriesExceeded):
        asyncio.run(wf_async())
    assert calls == max_attempts and sleeps == expected_sleeps


def test_step_max_interval_seconds(dbos: DBOS, monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []

    async def no_async_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    # Record only the step retry loop's sleeps, as in the overflow test above.
    monkeypatch.setattr(
        dbos_outcome, "time", SimpleNamespace(**{**vars(time), "sleep": sleeps.append})
    )
    monkeypatch.setattr(
        dbos_outcome,
        "asyncio",
        SimpleNamespace(**{**vars(asyncio), "sleep": no_async_sleep}),
    )

    @DBOS.step(
        retries_allowed=True, max_attempts=4, backoff_rate=10.0, max_interval_seconds=5
    )
    def flaky() -> None:
        raise ValueError("still down")

    @DBOS.step(
        retries_allowed=True, max_attempts=4, backoff_rate=10.0, max_interval_seconds=5
    )
    async def flaky_async() -> None:
        raise ValueError("still down")

    def plain() -> None:
        raise ValueError("still down")

    @DBOS.workflow()
    def wf() -> None:
        flaky()

    @DBOS.workflow()
    async def wf_async() -> None:
        await flaky_async()

    @DBOS.workflow()
    def wf_run_step() -> None:
        DBOS.run_step(
            {
                "retries_allowed": True,
                "max_attempts": 4,
                "backoff_rate": 10.0,
                "max_interval_seconds": 5,
            },
            plain,
        )

    # 1s, then 10s and 100s capped at 5s.
    for run in (wf, lambda: asyncio.run(wf_async()), wf_run_step):
        sleeps.clear()
        with pytest.raises(DBOSMaxStepRetriesExceeded):
            run()
        assert sleeps == [1, 5, 5]


def test_step_should_retry(dbos: DBOS) -> None:
    # A step that fails with a non-retryable exception should bail out on the
    # first failure instead of exhausting retries.
    step_counter = 0
    max_attempts = 4

    @DBOS.step(
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=max_attempts,
        should_retry=lambda e: not isinstance(e, ShouldRetryFatalError),
    )
    def fatal_step() -> None:
        nonlocal step_counter
        step_counter += 1
        raise ShouldRetryFatalError("no retry")

    @DBOS.workflow()
    def fatal_workflow() -> None:
        fatal_step()

    # should_retry returns False -> the original exception propagates, not
    # DBOSMaxStepRetriesExceeded.
    with pytest.raises(ShouldRetryFatalError, match="no retry"):
        fatal_workflow()
    assert step_counter == 1

    # Sanity check: a retryable exception exhausts max_attempts as usual.
    retryable_counter = 0

    @DBOS.step(
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=max_attempts,
        should_retry=lambda e: not isinstance(e, ShouldRetryFatalError),
    )
    def retryable_step() -> None:
        nonlocal retryable_counter
        retryable_counter += 1
        raise ShouldRetryRetryableError("retry")

    @DBOS.workflow()
    def retryable_workflow() -> None:
        retryable_step()

    with pytest.raises(DBOSMaxStepRetriesExceeded):
        retryable_workflow()
    assert retryable_counter == max_attempts


def test_run_step_should_retry(dbos: DBOS) -> None:
    # DBOS.run_step should honor should_retry passed via StepOptions.
    sync_counter = 0
    async_counter = 0

    def fatal_step() -> None:
        nonlocal sync_counter
        sync_counter += 1
        raise ShouldRetryFatalError("no retry sync")

    async def fatal_step_async() -> None:
        nonlocal async_counter
        async_counter += 1
        raise ShouldRetryFatalError("no retry async")

    @DBOS.workflow()
    def run_step_wf() -> None:
        with pytest.raises(ShouldRetryFatalError, match="no retry sync"):
            DBOS.run_step(
                {
                    "retries_allowed": True,
                    "max_attempts": 3,
                    "interval_seconds": 0,
                    "should_retry": lambda e: not isinstance(e, ShouldRetryFatalError),
                },
                fatal_step,
            )
        with pytest.raises(ShouldRetryFatalError, match="no retry async"):
            DBOS.run_step(
                {
                    "retries_allowed": True,
                    "max_attempts": 3,
                    "interval_seconds": 0,
                    "should_retry": lambda e: not isinstance(e, ShouldRetryFatalError),
                },
                fatal_step_async,
            )

    run_step_wf()
    # Each inner step should have run exactly once — no retries.
    assert sync_counter == 1
    assert async_counter == 1


@pytest.mark.asyncio
async def test_run_step_async_should_retry(dbos: DBOS) -> None:
    # DBOS.run_step_async should honor should_retry passed via StepOptions.
    counter = 0

    async def fatal_step_async() -> None:
        nonlocal counter
        counter += 1
        raise ShouldRetryFatalError("no retry")

    @DBOS.workflow()
    async def run_step_async_wf() -> None:
        with pytest.raises(ShouldRetryFatalError, match="no retry"):
            await DBOS.run_step_async(
                {
                    "retries_allowed": True,
                    "max_attempts": 3,
                    "interval_seconds": 0,
                    "should_retry": lambda e: not isinstance(e, ShouldRetryFatalError),
                },
                fatal_step_async,
            )

    await run_step_async_wf()
    assert counter == 1


@pytest.mark.asyncio
async def test_step_should_retry_async_validator(dbos: DBOS) -> None:
    # Async step paired with an async validator: the validator is awaited,
    # and returning False short-circuits retries.
    step_counter = 0
    max_attempts = 4

    async def is_retryable(e: BaseException) -> bool:
        await asyncio.sleep(0)  # actually async
        return not isinstance(e, ShouldRetryFatalError)

    @DBOS.step(
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=max_attempts,
        should_retry=is_retryable,
    )
    async def fatal_step_async() -> None:
        nonlocal step_counter
        step_counter += 1
        raise ShouldRetryFatalError("no retry")

    @DBOS.workflow()
    async def wf() -> None:
        await fatal_step_async()

    with pytest.raises(ShouldRetryFatalError, match="no retry"):
        await wf()
    assert step_counter == 1

    # And an async validator that returns True still exhausts retries.
    retry_counter = 0

    async def always_retry(e: BaseException) -> bool:
        return True

    @DBOS.step(
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=max_attempts,
        should_retry=always_retry,
    )
    async def retry_step_async() -> None:
        nonlocal retry_counter
        retry_counter += 1
        raise Exception("retry")

    @DBOS.workflow()
    async def retry_wf() -> None:
        await retry_step_async()

    with pytest.raises(DBOSMaxStepRetriesExceeded):
        await retry_wf()
    assert retry_counter == max_attempts

    # DBOS.run_step_async with an async validator: short-circuits on False.
    run_step_counter = 0

    async def run_step_fatal() -> None:
        nonlocal run_step_counter
        run_step_counter += 1
        raise ShouldRetryFatalError("no retry run_step")

    @DBOS.workflow()
    async def run_step_wf() -> None:
        await DBOS.run_step_async(
            {
                "retries_allowed": True,
                "max_attempts": max_attempts,
                "interval_seconds": 0,
                "should_retry": is_retryable,
            },
            run_step_fatal,
        )

    with pytest.raises(ShouldRetryFatalError, match="no retry run_step"):
        await run_step_wf()
    assert run_step_counter == 1


def test_step_should_retry_sync_step_async_validator_rejected(dbos: DBOS) -> None:
    # A sync step paired with an async validator should be rejected when
    # invoked as a step, since the coroutine can't be awaited from a sync context.
    async def is_retryable(e: BaseException) -> bool:
        return True

    @DBOS.step(
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=2,
        should_retry=is_retryable,
    )
    def bad_step() -> None:
        raise Exception("boom")

    @DBOS.workflow()
    def wf() -> None:
        bad_step()

    with pytest.raises(Exception, match="sync but should_retry is async"):
        wf()

    def bad_run_step() -> None:
        raise Exception("boom")

    @DBOS.workflow()
    def run_step_wf() -> None:
        DBOS.run_step(
            {
                "retries_allowed": True,
                "max_attempts": 2,
                "interval_seconds": 0,
                "should_retry": is_retryable,
            },
            bad_run_step,
        )

    with pytest.raises(Exception, match="sync but should_retry is async"):
        run_step_wf()


def test_step_should_retry_on_last_attempt(dbos: DBOS) -> None:
    # If should_retry returns False on the final attempt, the caught exception
    # should propagate instead of being wrapped as DBOSMaxStepRetriesExceeded.
    step_counter = 0
    max_attempts = 3

    @DBOS.step(
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=max_attempts,
        should_retry=lambda e: not isinstance(e, ShouldRetryFatalError),
    )
    def mixed_step() -> None:
        nonlocal step_counter
        step_counter += 1
        if step_counter < max_attempts:
            raise Exception("retry me")
        raise ShouldRetryFatalError("stop now")

    @DBOS.workflow()
    def mixed_workflow() -> None:
        mixed_step()

    with pytest.raises(ShouldRetryFatalError, match="stop now"):
        mixed_workflow()
    assert step_counter == max_attempts


def test_step_status(dbos: DBOS) -> None:
    step_counter = 0

    max_attempts = 5

    @DBOS.step(retries_allowed=True, interval_seconds=0, max_attempts=max_attempts)
    def failing_step() -> None:
        nonlocal step_counter
        step_status = DBOS.step_status
        assert step_status is not None
        assert step_status.step_id == 1
        assert step_status.current_attempt == step_counter
        assert step_status.max_attempts == max_attempts
        step_counter += 1
        if step_counter < max_attempts:
            raise Exception("fail")

    @DBOS.workflow()
    def failing_workflow() -> None:
        failing_step()

    assert failing_workflow() == None
    step_counter = 0


def test_recovery_during_retries(dbos: DBOS) -> None:
    step_counter = 0
    start_event = threading.Event()
    blocking_event = threading.Event()

    max_attempts = 3

    @DBOS.step(retries_allowed=True, interval_seconds=0, max_attempts=max_attempts)
    def failing_step() -> None:
        nonlocal step_counter
        step_counter += 1
        if step_counter < max_attempts:
            raise Exception("fail")
        else:
            start_event.set()
            blocking_event.wait()

    @DBOS.workflow()
    def failing_workflow() -> None:
        failing_step()

    handle = DBOS.start_workflow(failing_workflow)
    start_event.wait()
    recovery_handles = DBOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    blocking_event.set()
    assert handle.get_result() is None
    assert recovery_handles[0].get_result() is None


def test_keyboardinterrupt_during_retries(dbos: DBOS) -> None:
    # To test the issue raised in https://github.com/dbos-inc/dbos-transact-py/issues/260
    raise_interrupt = True

    max_attempts = 3

    @DBOS.step(retries_allowed=True, interval_seconds=0, max_attempts=max_attempts)
    def failing_step() -> None:
        if raise_interrupt:
            raise KeyboardInterrupt

    @DBOS.workflow()
    def failing_workflow() -> str:
        failing_step()
        workflow_id = DBOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    with pytest.raises(KeyboardInterrupt):
        failing_workflow()
    raise_interrupt = False
    recovery_handles = DBOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    assert recovery_handles[0].get_result() == recovery_handles[0].workflow_id


class KeywordOnlyError(Exception):
    """Pickles, but cannot be unpickled, like httpx.HTTPStatusError."""

    def __init__(self, message: str, *, status: int) -> None:
        super().__init__(message)
        self.status = status


class LockHoldingError(Exception):
    """Cannot be pickled at all."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.lock = threading.Lock()


@pytest.mark.parametrize("kind", ["keyword", "lock"])
@pytest.mark.parametrize("caught", [True, False])
def test_exhausted_retries_with_unpicklable_errors(
    dbos: DBOS, kind: str, caught: bool
) -> None:
    calls = 0
    raised: list[Exception] = []

    @DBOS.step(retries_allowed=True, interval_seconds=0, max_attempts=2)
    def primary() -> str:
        nonlocal calls
        calls += 1
        if kind == "keyword":
            raise KeywordOnlyError("rate limited", status=429)
        raise LockHoldingError("rate limited")

    @DBOS.step()
    def fallback() -> str:
        return "fallback"

    @DBOS.workflow()
    def workflow() -> str:
        try:
            return primary()
        except DBOSMaxStepRetriesExceeded as e:
            raised.append(e)
            if caught:
                return fallback()
            raise

    wfid = str(uuid.uuid4())
    if caught:
        with SetWorkflowID(wfid):
            assert workflow() == "fallback"
        # Recovery takes the same branch as the first run, without retrying the step.
        assert reexecute_workflow_by_id(dbos, wfid).get_result() == "fallback"
    else:
        with SetWorkflowID(wfid):
            with pytest.raises(DBOSMaxStepRetriesExceeded):
                workflow()
        with pytest.raises(DBOSMaxStepRetriesExceeded):
            DBOS.retrieve_workflow(wfid).get_result()
    assert calls == 2

    # The live exception keeps the originals; the recorded one names them.
    name = "KeywordOnlyError" if kind == "keyword" else "LockHoldingError"
    live = raised[0]
    assert isinstance(live, DBOSMaxStepRetriesExceeded)
    assert [type(e).__name__ for e in live.errors] == [name, name]
    recorded = DBOS.list_workflow_steps(wfid)[0]["error"]
    assert isinstance(recorded, DBOSMaxStepRetriesExceeded)
    assert [str(e) for e in recorded.errors] == [f"{name}: rate limited"] * 2


class BadException(Exception):
    def __init__(self, one: int, two: int) -> None:
        super().__init__(f"Message: {one}, {two}")


def test_error_serialization() -> None:
    # Verify that each exception that can be thrown in a workflow
    # is serializable and deserializable
    # DBOSMaxStepRetriesExceeded
    serializer = DefaultSerializer()
    e: Exception = DBOSMaxStepRetriesExceeded("step", 1, [Exception()])
    d = serializer.deserialize(serializer.serialize(e))
    assert isinstance(d, DBOSMaxStepRetriesExceeded)
    assert str(d) == str(e)
    assert isinstance(d.errors[0], Exception)
    # DBOSNotAuthorizedError
    e = DBOSNotAuthorizedError("no")
    d = serializer.deserialize(serializer.serialize(e))
    assert isinstance(d, DBOSNotAuthorizedError)
    assert str(d) == str(e)
    # DBOSQueueDeduplicatedError
    e = DBOSQueueDeduplicatedError("id", "queue", "dedup")
    d = serializer.deserialize(serializer.serialize(e))
    assert isinstance(d, DBOSQueueDeduplicatedError)
    assert str(d) == str(e)
    # AwaitedWorkflowCancelledError
    e = DBOSAwaitedWorkflowCancelledError("id")
    d = serializer.deserialize(serializer.serialize(e))
    assert isinstance(d, DBOSAwaitedWorkflowCancelledError)
    assert str(d) == str(e)

    # Test safe_deserialize

    bad_exception = BadException(1, 2)
    with pytest.raises(TypeError):
        serializer.deserialize(serializer.serialize(bad_exception))
    input, output, exception = safe_deserialize(
        serializer,
        serializer.name(),
        "my_id",
        serialized_input=None,
        serialized_exception=serializer.serialize(bad_exception),
        serialized_output=None,
    )
    assert input is None
    assert output is None
    assert isinstance(exception, str)


def test_workflow_error_serialization(dbos: DBOS, client: DBOSClient) -> None:

    @DBOS.step()
    def step() -> None:
        raise BadException(1, 2)

    @DBOS.workflow()
    def workflow() -> None:
        step()

    handle = DBOS.start_workflow(workflow)

    with pytest.raises(BadException):
        handle.get_result()

    workflows = DBOS.list_workflows()
    assert len(workflows) == 1
    assert workflows[0].error is not None

    steps = DBOS.list_workflow_steps(handle.workflow_id)
    assert len(steps) == 1
    assert steps[0]["error"] is not None

    status = handle.get_status()
    assert status.error is not None

    status = client.retrieve_workflow(handle.workflow_id).get_status()
    assert status.error is not None


def test_nonserializable_return(dbos: DBOS) -> None:
    @DBOS.step()
    def step() -> Generator[str, Any, None]:
        yield "val"

    @DBOS.workflow()
    def workflow() -> None:
        step()

    with pytest.raises(TypeError):
        workflow()


def test_recovery_attempts(dbos: DBOS, config: DBOSConfig) -> None:

    config["application_version"] = "0.0.1"
    DBOS.destroy()
    dbos = DBOS(config=config)
    DBOS.launch()

    event = threading.Event()

    child_id = str(uuid.uuid4())

    @DBOS.workflow(max_recovery_attempts=1)
    def child_workflow() -> None:
        event.wait()

    @DBOS.workflow(max_recovery_attempts=2)
    def parent_workflow() -> None:
        with SetWorkflowID(child_id):
            child_workflow()
        event.wait()

    DBOS.register_queue("test_queue", polling_interval_sec=0.1)

    parent_handle = DBOS.enqueue_workflow("test_queue", parent_workflow)
    child_handle: WorkflowHandle[None] = DBOS.retrieve_workflow(
        child_id, existing_workflow=False
    )

    def check_attempt_1() -> None:
        assert parent_handle.get_status().recovery_attempts == 1
        assert child_handle.get_status().recovery_attempts == 1

    retry_until_success(check_attempt_1)

    DBOS.destroy()
    dbos = DBOS(config=config)
    DBOS.launch()

    def check_attempt_2() -> None:
        assert parent_handle.get_status().recovery_attempts == 2
        assert child_handle.get_status().recovery_attempts == 2

    retry_until_success(check_attempt_2)

    DBOS.destroy()
    dbos = DBOS(config=config)
    DBOS.launch()

    def check_attempt_3() -> None:
        assert parent_handle.get_status().recovery_attempts == 3
        assert child_handle.get_status().recovery_attempts == 3
        assert (
            child_handle.get_status().status
            == WorkflowStatusString.MAX_RECOVERY_ATTEMPTS_EXCEEDED.value
        )
        assert parent_handle.get_status().status == WorkflowStatusString.ERROR.value
        assert isinstance(
            parent_handle.get_status().error,
            DBOSAwaitedWorkflowMaxRecoveryAttemptsExceeded,
        )

    retry_until_success(check_attempt_3)
    event.set()
    DBOS.destroy(destroy_registry=True)


def test_get_result_no_hang_on_connection_invalidated_error(
    dbos: DBOS, skip_with_sqlite: None
) -> None:
    """Test that a DBAPIError doesn't poison the parent workflow's get_result()
    (check_workflow_result is wrapped in db_retry, so if we just rethrow an error that contains
    a db retryable error from the child, get_result() is stuck retrying forever
    """
    # Dedicated engine so reproducing the timeout doesn't disturb the sys-db pool.
    boom_engine = sa.create_engine(dbos._sys_db.engine.url)

    @DBOS.step()
    def boom_step() -> None:
        with boom_engine.begin() as c:
            c.execute(sa.text("SET LOCAL idle_in_transaction_session_timeout = '400'"))
            c.execute(sa.text("SELECT 1"))
            time.sleep(1.0)  # leave the transaction idle past the timeout
            c.execute(sa.text("SELECT 1"))  # -> InternalError, connection_invalidated

    @DBOS.workflow()
    def child() -> None:
        boom_step()

    handle: WorkflowHandle[None] = DBOS.start_workflow(child)

    with pytest.raises(DBAPIError):
        handle.get_result()

    poll_handle: WorkflowHandle[None] = DBOS.retrieve_workflow(handle.workflow_id)
    outcome: dict[str, Any] = {}

    def retrieve() -> None:
        try:
            poll_handle.get_result()
            outcome["returned"] = True
        except Exception as e:
            outcome["exc"] = e

    t = threading.Thread(target=retrieve, daemon=True)
    t.start()
    t.join(timeout=15)

    assert not t.is_alive(), (
        "get_result() hung: db_retry treated the child's stored "
        "connection-invalidated DBAPIError as a retriable connection failure"
    )
    exc = outcome.get("exc")
    assert isinstance(exc, DBAPIError), f"expected DBAPIError, got {outcome!r}"
    # pg8000 reports only that the connection ended.
    assert using_pg8000() or "idle-in-transaction" in str(exc)
    boom_engine.dispose()


def test_retriable_sqlite_exception() -> None:
    from sqlalchemy.exc import IntegrityError, OperationalError

    from dbos._utils import retriable_sqlite_exception

    # "database is locked" is retriable
    assert retriable_sqlite_exception(Exception("database is locked"))
    # Unrelated errors are not retriable
    assert not retriable_sqlite_exception(Exception("syntax error"))
    # Real lock contention carries the message on the driver's own error
    assert retriable_sqlite_exception(
        OperationalError("SELECT 1", None, Exception("database is locked"))
    )
    # A bound parameter that merely looks like lock contention is not retriable
    assert not retriable_sqlite_exception(
        IntegrityError(
            "INSERT INTO streams (value) VALUES (?)",
            ("database is locked",),
            Exception("FOREIGN KEY constraint failed"),
        )
    )


def _make_status_row(dbos: DBOS, workflow_id: str) -> None:
    """Run a trivial workflow under a fixed id so a workflow_status row exists
    (operation_outputs and notifications both FK to it)."""

    @DBOS.workflow()
    def _noop() -> None:
        return None

    with SetWorkflowID(workflow_id):
        _noop()


def test_recv_consume_idempotent_on_db_retry(dbos: DBOS) -> None:
    """recv_consume is wrapped in db_retry, which re-runs the whole body if the
    connection drops after the consume committed but before the result was
    acknowledged. The re-run must return the already-recorded message rather
    than consume a *second* message (or raise a spurious conflict from
    re-recording the result at the same function_id)."""
    dest_id = str(uuid.uuid4())
    _make_status_row(dbos, dest_id)

    DBOS.send(dest_id, "msg1")
    DBOS.send(dest_id, "msg2")

    function_id = 1
    start_time = int(time.time() * 1000)

    # Which of the two messages is consumed first depends on created_at_epoch_ms
    # ordering, which can tie under coarse timestamp resolution -- the
    # idempotency property holds for either, so don't assume an order.
    with writing_as_owner(dbos._sys_db, dest_id):
        first = dbos._sys_db.recv_consume(dest_id, function_id, None, start_time)
        assert first in ("msg1", "msg2")

        # A db_retry re-run re-invokes recv_consume with identical arguments. It must
        # return the same already-recorded message, not consume the other one.
        replay = dbos._sys_db.recv_consume(dest_id, function_id, None, start_time)
        assert replay == first

    # The replay must not have consumed the second message.
    with dbos._sys_db.engine.connect() as c:
        unconsumed = c.execute(
            sa.select(SystemSchema.notifications.c.message).where(
                SystemSchema.notifications.c.destination_uuid == dest_id,
                SystemSchema.notifications.c.consumed == False,
            )
        ).fetchall()
    assert len(unconsumed) == 1


def test_recv_consume_idempotent_on_timeout(dbos: DBOS) -> None:
    """The idempotency path must also round-trip the no-message (timeout) case,
    where the recorded output is a serialized None rather than NULL."""
    dest_id = str(uuid.uuid4())
    _make_status_row(dbos, dest_id)

    function_id = 1
    start_time = int(time.time() * 1000)

    # No message available: records None as the durable result.
    with writing_as_owner(dbos._sys_db, dest_id):
        first = dbos._sys_db.recv_consume(dest_id, function_id, None, start_time)
    assert first is None

    # Re-run returns the recorded None, not a freshly consumed message even if
    # one has since arrived.
    DBOS.send(dest_id, "late")
    with writing_as_owner(dbos._sys_db, dest_id):
        replay = dbos._sys_db.recv_consume(dest_id, function_id, None, start_time)
    assert replay is None

    with dbos._sys_db.engine.connect() as c:
        unconsumed = c.execute(
            sa.select(SystemSchema.notifications.c.message).where(
                SystemSchema.notifications.c.destination_uuid == dest_id,
                SystemSchema.notifications.c.consumed == False,
            )
        ).fetchall()
    assert len(unconsumed) == 1


def test_recv_consume_recorded_rejects_stale_owner(dbos: DBOS) -> None:
    """The recorded-result path of recv_consume checks ownership like the consume path does."""
    dest_id = str(uuid.uuid4())
    _make_status_row(dbos, dest_id)
    owner = str(uuid.uuid4())
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .where(SystemSchema.workflow_status.c.workflow_uuid == dest_id)
            .values(owner_xid=owner)
        )
    DBOS.send(dest_id, "msg")
    function_id = 1
    start_time = int(time.time() * 1000)

    def consume_as(owner_xid: str) -> Any:
        ctx = DBOSContext()
        ctx.workflow_id = dest_id
        ctx.owner_xid = owner_xid
        prev = get_local_dbos_context()
        _set_local_dbos_context(ctx)
        try:
            return dbos._sys_db.recv_consume(dest_id, function_id, None, start_time)
        finally:
            _set_local_dbos_context(prev)

    assert consume_as(owner) == "msg"
    with pytest.raises(DBOSWorkflowConflictIDError):
        consume_as(str(uuid.uuid4()))
    assert consume_as(owner) == "msg"


class _RetryOnceEngine:
    """Engine proxy whose first begin() on the test's own thread raises a
    retriable error (a simulated dropped connection), forcing the surrounding
    db_retry loop to re-run its body exactly once. Calls from other threads
    (background pollers) and all later calls delegate to the real engine."""

    def __init__(self, real: Any, thread_id: int) -> None:
        self._real = real
        self._thread_id = thread_id
        self.fired = False

    def begin(self) -> Any:
        if not self.fired and threading.get_ident() == self._thread_id:
            self.fired = True
            # connection_invalidated makes this retriable on both pg and sqlite
            raise DBAPIError(
                "SELECT 1",
                None,
                Exception("simulated dropped connection"),
                connection_invalidated=True,
            )
        return self._real.begin()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


def test_record_get_result_increments_function_id_once_on_db_retry(
    dbos: DBOS,
) -> None:
    """record_get_result increments ctx.function_id once as part of recording
    the get_result step. The increment must happen outside the db_retry loop:
    if the DB write retries, the function_id must not advance a second time, or
    the workflow's step sequence desyncs from its recorded history."""
    workflow_id = str(uuid.uuid4())
    _make_status_row(dbos, workflow_id)

    ctx = DBOSContext()
    ctx.workflow_id = workflow_id
    ctx.function_id = 0
    # A stand-in execution takes ownership of the completed row.
    ctx.owner_xid = str(uuid.uuid4())
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .where(SystemSchema.workflow_status.c.workflow_uuid == workflow_id)
            .values(owner_xid=ctx.owner_xid)
        )
    assert ctx.is_workflow()

    real_engine = dbos._sys_db.engine
    proxy = _RetryOnceEngine(real_engine, threading.get_ident())

    prev = get_local_dbos_context()
    _set_local_dbos_context(ctx)
    try:
        dbos._sys_db.engine = proxy  # type: ignore[assignment]
        dbos._sys_db.record_get_result(
            str(uuid.uuid4()),
            "some-output",
            None,
            None,
            started_at_epoch_ms=int(time.time() * 1000),
        )
    finally:
        dbos._sys_db.engine = real_engine
        _set_local_dbos_context(prev)

    # The injected failure actually forced a retry...
    assert proxy.fired
    # ...but the function_id advanced exactly once (0 -> 1).
    assert ctx.function_id == 1

    # Exactly one get_result row was recorded, at that function_id.
    with dbos._sys_db.engine.connect() as c:
        rows = c.execute(
            sa.select(SystemSchema.operation_outputs.c.function_id).where(
                SystemSchema.operation_outputs.c.workflow_uuid == workflow_id,
                SystemSchema.operation_outputs.c.function_name == "DBOS.getResult",
            )
        ).fetchall()
    assert [r[0] for r in rows] == [1]


@pytest.mark.asyncio
async def test_step_timeout_bounds_step_duration(dbos: DBOS) -> None:
    """The same body is cancelled under a short timeout and completes under a
    long one, so the value is the real deadline and not just a label on the
    error. The cancelled step observes CancelledError and runs its cleanup."""
    invocations = 0
    step_cancelled = False
    cleanup_ran = False

    async def half_second_step() -> str:
        nonlocal invocations, step_cancelled, cleanup_ran
        invocations += 1
        try:
            await asyncio.sleep(0.5)
            return "done"
        except asyncio.CancelledError:
            step_cancelled = True
            raise
        finally:
            cleanup_ran = True

    @DBOS.workflow()
    async def short_timeout_wf() -> str:
        return await DBOS.run_step_async({"timeout_seconds": 0.2}, half_second_step)

    @DBOS.workflow()
    async def long_timeout_wf() -> str:
        return await DBOS.run_step_async({"timeout_seconds": 20}, half_second_step)

    start = time.time()
    with pytest.raises(DBOSStepTimeoutError) as exc_info:
        await short_timeout_wf()
    assert time.time() - start < 2.0
    assert exc_info.value.timeout_seconds == 0.2
    assert "half_second_step" in exc_info.value.step_name
    assert step_cancelled
    assert cleanup_ran

    assert await long_timeout_wf() == "done"
    assert invocations == 2


@pytest.mark.asyncio
async def test_step_timeout_is_checkpointed_and_replayed(dbos: DBOS) -> None:
    """A timeout is a durable step failure: it is recorded as the step's error
    and replayed from that record without re-running the body."""
    invocations = 0

    @DBOS.step(timeout_seconds=0.2)
    async def slow_step() -> str:
        nonlocal invocations
        invocations += 1
        await asyncio.sleep(60)
        return "should-not-reach"

    @DBOS.workflow()
    async def catching_wf() -> str:
        try:
            return await slow_step()
        except DBOSStepTimeoutError:
            return "caught"

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert await catching_wf() == "caught"
    assert invocations == 1

    steps = await DBOS.list_workflow_steps_async(wfid)
    entries = [s for s in steps if "slow_step" in s["function_name"]]
    assert len(entries) == 1
    assert entries[0]["output"] is None
    recorded_error = entries[0]["error"]
    assert isinstance(recorded_error, DBOSStepTimeoutError)
    assert recorded_error.timeout_seconds == 0.2

    # Forking past the step replays the recorded timeout instead of re-running.
    forked = await DBOS.fork_workflow_async(wfid, entries[0]["function_id"] + 1)
    assert (await forked.get_result()) == "caught"
    assert invocations == 1


@pytest.mark.asyncio
async def test_step_timeout_preserves_step_outcomes(dbos: DBOS) -> None:
    """A timeout doesn't distort ordinary outcomes: a step that fails for its
    own reason is recorded as that failure, and one that swallows the
    cancellation still fails with a timeout rather than returning a value."""

    @DBOS.step(timeout_seconds=30)
    async def boom_step() -> None:
        raise ValueError("boom")

    @DBOS.workflow()
    async def boom_wf() -> None:
        await boom_step()

    boom_wfid = str(uuid.uuid4())
    with pytest.raises(ValueError, match="boom"):
        with SetWorkflowID(boom_wfid):
            await boom_wf()

    steps = await DBOS.list_workflow_steps_async(boom_wfid)
    entries = [s for s in steps if "boom_step" in s["function_name"]]
    assert len(entries) == 1
    assert entries[0]["output"] is None
    assert isinstance(entries[0]["error"], ValueError)

    @DBOS.step(timeout_seconds=0.2)
    async def stubborn_step() -> str:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            pass
        return "suppressed"

    @DBOS.workflow()
    async def stubborn_wf() -> str:
        return await stubborn_step()

    stubborn_wfid = str(uuid.uuid4())
    with pytest.raises(DBOSStepTimeoutError):
        with SetWorkflowID(stubborn_wfid):
            await stubborn_wf()

    steps = await DBOS.list_workflow_steps_async(stubborn_wfid)
    entries = [s for s in steps if "stubborn_step" in s["function_name"]]
    assert len(entries) == 1
    assert entries[0]["output"] is None
    assert isinstance(entries[0]["error"], DBOSStepTimeoutError)


@pytest.mark.asyncio
async def test_step_timeout_with_retries(dbos: DBOS) -> None:
    """A timeout is a retryable failure and each attempt gets its own budget:
    attempt 1 burns the whole 0.6s, and attempt 2 then sleeps 0.2s and still
    succeeds — which it can only do against a fresh budget, since a budget
    shared across attempts would already be spent. Exhausting the attempts
    raises, and should_retry can opt out."""
    fresh_invocations = 0

    @DBOS.step(
        timeout_seconds=0.6, retries_allowed=True, max_attempts=3, interval_seconds=0.3
    )
    async def flaky_step() -> str:
        nonlocal fresh_invocations
        fresh_invocations += 1
        if fresh_invocations == 1:
            await asyncio.sleep(60)
            return "should-not-reach"
        # Must actually await real time: a bare `sleep(0)` completes even on a
        # zero-length budget, so it would pass under a shared deadline too.
        await asyncio.sleep(0.2)
        return "done"

    @DBOS.workflow()
    async def fresh_budget_wf() -> str:
        return await flaky_step()

    assert await fresh_budget_wf() == "done"
    assert fresh_invocations == 2

    exhausted_invocations = 0
    max_attempts = 3

    @DBOS.step(
        timeout_seconds=0.2,
        retries_allowed=True,
        max_attempts=max_attempts,
        interval_seconds=0,
    )
    async def always_slow_step() -> None:
        nonlocal exhausted_invocations
        exhausted_invocations += 1
        await asyncio.sleep(60)

    @DBOS.workflow()
    async def exhausted_wf() -> None:
        await always_slow_step()

    with pytest.raises(DBOSMaxStepRetriesExceeded) as exc_info:
        await exhausted_wf()
    assert exhausted_invocations == max_attempts
    assert all(isinstance(e, DBOSStepTimeoutError) for e in exc_info.value.errors)

    opted_out_invocations = 0

    @DBOS.step(
        timeout_seconds=0.2,
        retries_allowed=True,
        max_attempts=3,
        interval_seconds=0,
        should_retry=lambda e: not isinstance(e, DBOSStepTimeoutError),
    )
    async def no_retry_step() -> None:
        nonlocal opted_out_invocations
        opted_out_invocations += 1
        await asyncio.sleep(60)

    @DBOS.workflow()
    async def no_retry_wf() -> None:
        await no_retry_step()

    with pytest.raises(DBOSStepTimeoutError):
        await no_retry_wf()
    assert opted_out_invocations == 1


def test_step_timeout_via_run_step(dbos: DBOS) -> None:
    """An async step invoked through run_step from a sync workflow, where it
    runs on the background event loop, still times out."""
    step_cancelled = False

    async def slow_step() -> None:
        nonlocal step_cancelled
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            step_cancelled = True
            raise

    @DBOS.workflow()
    def sync_timeout_wf() -> None:
        DBOS.run_step({"timeout_seconds": 0.2}, slow_step)

    with pytest.raises(DBOSStepTimeoutError):
        sync_timeout_wf()
    assert step_cancelled


@pytest.mark.asyncio
async def test_step_timeout_inert_outside_workflow(dbos: DBOS) -> None:
    """Outside a workflow a step is a normal function call, so the timeout does
    not apply."""
    invocations = 0

    @DBOS.step(timeout_seconds=0.1)
    async def slow_step() -> str:
        nonlocal invocations
        invocations += 1
        await asyncio.sleep(0.5)
        return "done"

    assert await slow_step() == "done"
    assert invocations == 1

    assert await DBOS.run_step_async({"timeout_seconds": 0.1}, slow_step) == "done"
    assert invocations == 2


def test_step_timeout_rejects_invalid_config(dbos: DBOS) -> None:
    """A timeout on a sync step, or one that isn't a positive finite number, is
    rejected — at decoration time, and at invocation time via StepOptions."""
    with pytest.raises(DBOSException, match="only supported for async steps"):

        @DBOS.step(timeout_seconds=1)
        def sync_step() -> None:
            pass

    for bad in (0, float("nan"), float("inf")):
        with pytest.raises(DBOSException, match="positive and finite"):

            @DBOS.step(timeout_seconds=bad)
            async def bad_timeout_step() -> None:
                pass

    def plain_sync_step() -> None:
        pass

    async def plain_async_step() -> None:
        pass

    @DBOS.workflow()
    def run_step_wf() -> None:
        with pytest.raises(DBOSException, match="only supported for async steps"):
            DBOS.run_step({"timeout_seconds": 1}, plain_sync_step)
        with pytest.raises(DBOSException, match="positive and finite"):
            DBOS.run_step({"timeout_seconds": -1}, plain_async_step)

    run_step_wf()


@pytest.mark.asyncio
async def test_step_timeout_with_workflow_cancellation(dbos: DBOS) -> None:
    """Timeout and preemption compose. The timeout fires when it is reached
    first; a cancellation reached first preempts the step instead, recording no
    outcome so the step re-runs on resume."""

    @DBOS.step(preemptible=True, timeout_seconds=0.2)
    async def slow_step() -> None:
        await asyncio.sleep(60)

    @DBOS.workflow()
    async def timeout_first_wf() -> None:
        await slow_step()

    with pytest.raises(DBOSStepTimeoutError):
        await timeout_first_wf()

    invocations = 0
    step_started = asyncio.Event()

    @DBOS.step(preemptible=True, timeout_seconds=30)
    async def cancellable_step() -> str:
        nonlocal invocations
        invocations += 1
        if invocations == 1:
            step_started.set()
            await asyncio.sleep(60)
            return "should-not-reach"
        return "done"

    @DBOS.workflow()
    async def cancel_first_wf() -> str:
        return await cancellable_step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await DBOS.start_workflow_async(cancel_first_wf)

    await step_started.wait()
    await DBOS.cancel_workflow_async(wfid)
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        await handle.get_result()

    resumed = await DBOS.resume_workflow_async(wfid)
    assert (await resumed.get_result()) == "done"
    assert invocations == 2

    # The preempted attempt left no record, so only the successful run is kept.
    steps = await DBOS.list_workflow_steps_async(wfid)
    entries = [s for s in steps if "cancellable_step" in s["function_name"]]
    assert len(entries) == 1
    assert entries[0]["output"] == "done"
    assert entries[0]["error"] is None


@pytest.mark.asyncio
async def test_step_timeout_does_not_claim_a_cancelled_step(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cancellation that reaches the step first keeps it even when the
    deadline elapses while the step is still cleaning up: no outcome is
    recorded, so the step re-runs on resume rather than replaying a timeout.

    Guards the unbounded cleanup wait in the supervisor — refactoring it to
    re-check the deadline would let the timeout reclaim the cancelled step."""
    from dbos import _core as dbos_core

    # At the 1s production interval the poller gets one chance to observe the
    # cancellation before the deadline, so a single slow status query flips the
    # outcome. Poll fast enough that the observation is not the thing under test.
    monkeypatch.setattr(dbos_core, "_PREEMPTIBLE_POLL_INTERVAL_SEC", 0.05)

    invocations = 0
    step_started = asyncio.Event()

    # The poller notices the cancellation well inside the 1.5s deadline; the
    # step then spends 2s cleaning up, so the deadline elapses mid-cleanup.
    @DBOS.step(preemptible=True, timeout_seconds=1.5)
    async def slow_cleanup_step() -> str:
        nonlocal invocations
        invocations += 1
        if invocations == 1:
            step_started.set()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                await asyncio.sleep(2)
                raise
            return "should-not-reach"
        return "done"

    @DBOS.workflow()
    async def slow_cleanup_wf() -> str:
        return await slow_cleanup_step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await DBOS.start_workflow_async(slow_cleanup_wf)

    await step_started.wait()
    await DBOS.cancel_workflow_async(wfid)
    with pytest.raises(DBOSAwaitedWorkflowCancelledError):
        await handle.get_result()

    assert not await DBOS.list_workflow_steps_async(wfid)

    resumed = await DBOS.resume_workflow_async(wfid)
    assert (await resumed.get_result()) == "done"
    assert invocations == 2

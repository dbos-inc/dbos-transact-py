import asyncio
import threading
import uuid
from typing import Any, List, Optional, Tuple

import pytest
import sqlalchemy as sa

from dbos import DBOS, SetWorkflowID
from dbos._error import (
    DBOSException,
    DBOSMaxStepRetriesExceeded,
    DBOSStepTimeoutError,
    DBOSUnserializableStepError,
)
from dbos._schemas.system_database import SystemSchema

from .conftest import reexecute_workflow_by_id


class RetryableError(Exception):
    pass


class FatalError(Exception):
    pass


class KeywordOnlyError(Exception):
    """Pickles, but cannot be unpickled: its constructor needs a keyword argument."""

    def __init__(self, message: str, *, code: int) -> None:
        super().__init__(message)
        self.code = code


class LockHoldingError(Exception):
    """Cannot be pickled at all."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.lock = threading.Lock()


def make_error(kind: str) -> Exception:
    return (
        KeywordOnlyError("bad", code=503)
        if kind == "keyword"
        else LockHoldingError("bad")
    )


def journal(wfid: str) -> List[Tuple[int, str, bool]]:
    """(step ID, name, failed) for each recorded step."""
    return [
        (s["function_id"], s["function_name"], s["error"] is not None)
        for s in DBOS.list_workflow_steps(wfid)
    ]


def delete_steps_from(dbos: DBOS, wfid: str, function_id: int) -> None:
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.delete(SystemSchema.operation_outputs).where(
                SystemSchema.operation_outputs.c.workflow_uuid == wfid,
                SystemSchema.operation_outputs.c.function_id >= function_id,
            )
        )


def test_durable_retries_checkpoint_each_attempt(dbos: DBOS) -> None:
    calls = 0
    attempts_seen: List[Any] = []

    @DBOS.step(
        durable_retries=True, retries_allowed=True, interval_seconds=0, max_attempts=4
    )
    def flaky() -> str:
        nonlocal calls
        calls += 1
        status = DBOS.step_status
        if status is not None:
            attempts_seen.append((status.step_id, status.current_attempt))
        if calls < 3:
            raise RetryableError(f"fail {calls}")
        return "ok"

    @DBOS.step()
    def after() -> int:
        step_id = DBOS.step_id
        assert step_id is not None
        return step_id

    @DBOS.workflow()
    def workflow() -> Tuple[str, int]:
        return flaky(), after()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert workflow() == ("ok", 8)
    assert calls == 3
    assert attempts_seen == [(1, 0), (3, 1), (5, 2)]
    name = flaky.__qualname__
    assert journal(wfid) == [
        (1, name, True),
        (2, "DBOS.sleep", False),
        (3, name, True),
        (4, "DBOS.sleep", False),
        (5, name, False),
        (8, after.__qualname__, False),
    ]

    # Replay runs no attempt again.
    assert reexecute_workflow_by_id(dbos, wfid).get_result() == ("ok", 8)
    assert calls == 3

    # A crash after attempt 1's retry was recorded resumes at attempt 2.
    delete_steps_from(dbos, wfid, 5)
    assert reexecute_workflow_by_id(dbos, wfid).get_result() == ("ok", 8)
    assert calls == 4

    # Outside a workflow the step is a plain call.
    calls = 0
    with pytest.raises(RetryableError):
        flaky()
    assert calls == 1


@pytest.mark.asyncio
async def test_durable_retries_async(dbos: DBOS) -> None:
    calls = 0

    @DBOS.step(
        durable_retries=True, retries_allowed=True, interval_seconds=0, max_attempts=3
    )
    async def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 2:
            raise RetryableError("fail")
        return "ok"

    @DBOS.workflow()
    async def workflow() -> str:
        return await flaky()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert await workflow() == "ok"
    assert calls == 2
    name = flaky.__qualname__
    expected = [(1, name, True), (2, "DBOS.sleep", False), (3, name, False)]
    assert await asyncio.to_thread(journal, wfid) == expected

    replayed = await asyncio.to_thread(
        lambda: reexecute_workflow_by_id(dbos, wfid).get_result()
    )
    assert replayed == "ok"
    assert calls == 2


def test_durable_retries_exhausted(dbos: DBOS) -> None:
    calls = 0

    @DBOS.step(
        durable_retries=True, retries_allowed=True, interval_seconds=0, max_attempts=3
    )
    def broken() -> None:
        nonlocal calls
        calls += 1
        raise RetryableError(f"fail {calls}")

    @DBOS.step()
    def after() -> int:
        step_id = DBOS.step_id
        assert step_id is not None
        return step_id

    @DBOS.workflow()
    def workflow() -> Tuple[List[str], int]:
        try:
            broken()
        except DBOSMaxStepRetriesExceeded as e:
            return [str(err) for err in e.errors], after()
        raise AssertionError("expected DBOSMaxStepRetriesExceeded")

    wfid = str(uuid.uuid4())
    expected = (["fail 1", "fail 2", "fail 3"], 6)
    with SetWorkflowID(wfid):
        assert workflow() == expected
    assert calls == 3
    steps = DBOS.list_workflow_steps(wfid)
    assert isinstance(steps[4]["error"], DBOSMaxStepRetriesExceeded)
    assert [s["function_id"] for s in steps] == [1, 2, 3, 4, 5, 6]

    assert reexecute_workflow_by_id(dbos, wfid).get_result() == expected
    assert calls == 3


def test_durable_retries_replay_ignores_should_retry(dbos: DBOS) -> None:
    calls = 0
    retry_fatal = False

    def should_retry(e: BaseException) -> bool:
        return retry_fatal or not isinstance(e, FatalError)

    @DBOS.step(
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=5,
        should_retry=should_retry,
    )
    def step() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RetryableError("transient")
        if calls == 2:
            raise FatalError("fatal")
        return "ok"

    @DBOS.workflow()
    def workflow() -> str:
        return step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(FatalError):
            workflow()
    assert calls == 2
    name = step.__qualname__
    assert journal(wfid) == [(1, name, True), (2, "DBOS.sleep", False), (3, name, True)]

    # The recorded history, not the predicate, decides on replay.
    retry_fatal = True
    with pytest.raises(FatalError):
        reexecute_workflow_by_id(dbos, wfid).get_result()
    assert calls == 2


def test_durable_retries_checkpoint_should_retry_error(dbos: DBOS) -> None:
    calls = 0

    def should_retry(e: BaseException) -> bool:
        raise FatalError("invalid retry policy")

    @DBOS.step(
        durable_retries=True,
        retries_allowed=True,
        max_attempts=2,
        should_retry=should_retry,
    )
    def step() -> None:
        nonlocal calls
        calls += 1
        raise RetryableError("transient")

    @DBOS.workflow()
    def workflow() -> None:
        step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid), pytest.raises(FatalError, match="invalid retry policy"):
        workflow()
    with pytest.raises(FatalError, match="invalid retry policy"):
        reexecute_workflow_by_id(dbos, wfid).get_result()
    assert calls == 1
    assert journal(wfid) == [(1, step.__qualname__, True)]


@pytest.mark.asyncio
async def test_durable_retries_checkpoint_async_should_retry_error(dbos: DBOS) -> None:
    calls = 0

    async def should_retry(e: BaseException) -> bool:
        if calls == 1:
            return True
        raise FatalError("invalid retry policy")

    @DBOS.step(
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=3,
        should_retry=should_retry,
    )
    async def step() -> None:
        nonlocal calls
        calls += 1
        raise RetryableError("transient")

    @DBOS.workflow()
    async def workflow() -> None:
        await step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid), pytest.raises(FatalError, match="invalid retry policy"):
        await workflow()
    with pytest.raises(FatalError, match="invalid retry policy"):
        await asyncio.to_thread(
            lambda: reexecute_workflow_by_id(dbos, wfid).get_result()
        )
    assert calls == 2
    name = step.__qualname__
    assert await asyncio.to_thread(journal, wfid) == [
        (1, name, True),
        (2, "DBOS.sleep", False),
        (3, name, True),
    ]


def test_durable_retries_backoff(dbos: DBOS) -> None:
    calls = 0

    @DBOS.step(
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0.1,
        backoff_rate=2.0,
        max_interval_seconds=0.2,
        max_attempts=4,
    )
    def flaky() -> None:
        nonlocal calls
        calls += 1
        if calls < 4:
            raise RetryableError("fail")

    @DBOS.workflow()
    def workflow() -> None:
        flaky()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        workflow()
    sleeps = [
        s for s in DBOS.list_workflow_steps(wfid) if s["function_id"] in (2, 4, 6)
    ]
    assert [s["function_name"] for s in sleeps] == ["DBOS.sleep"] * 3
    durations = []
    for s in sleeps:
        assert s["started_at_epoch_ms"] is not None
        assert s["completed_at_epoch_ms"] is not None
        durations.append(s["completed_at_epoch_ms"] - s["started_at_epoch_ms"])
    # The third backoff (400ms) is capped; only millisecond truncation separates the stamps.
    assert [abs(d - e) <= 1 for d, e in zip(durations, [100, 200, 200])] == [True] * 3


@pytest.mark.asyncio
async def test_durable_retries_concurrent_step_ids(dbos: DBOS) -> None:
    calls = {"a": 0, "b": 0}

    async def flaky(key: str, failures: int) -> str:
        calls[key] += 1
        if calls[key] <= failures:
            raise RetryableError(key)
        return key

    @DBOS.step(
        durable_retries=True, retries_allowed=True, interval_seconds=0, max_attempts=3
    )
    async def step_a() -> str:
        return await flaky("a", 2)

    @DBOS.step(
        durable_retries=True, retries_allowed=True, interval_seconds=0, max_attempts=3
    )
    async def step_b() -> str:
        return await flaky("b", 0)

    @DBOS.step()
    async def after() -> int:
        step_id = DBOS.step_id
        assert step_id is not None
        return step_id

    @DBOS.workflow()
    async def workflow() -> Tuple[List[str], int]:
        results = await asyncio.gather(step_a(), step_b())
        return list(results), await after()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert await workflow() == (["a", "b"], 11)
    # Each step owns a fixed block, however many attempts it needs.
    steps = await asyncio.to_thread(journal, wfid)
    a, b = step_a.__qualname__, step_b.__qualname__
    assert steps == [
        (1, a, True),
        (2, "DBOS.sleep", False),
        (3, a, True),
        (4, "DBOS.sleep", False),
        (5, a, False),
        (6, b, False),
        (11, after.__qualname__, False),
    ]


@pytest.mark.asyncio
async def test_durable_retries_timeout_per_attempt(dbos: DBOS) -> None:
    calls = 0

    @DBOS.step(
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=2,
        timeout_seconds=0.2,
    )
    async def slow_then_fast() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.sleep(30)
        return "ok"

    @DBOS.workflow()
    async def workflow() -> str:
        return await slow_then_fast()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert await workflow() == "ok"
    steps = await DBOS.list_workflow_steps_async(wfid)
    assert isinstance(steps[0]["error"], DBOSStepTimeoutError)
    assert steps[2]["output"] == "ok"


def test_durable_retries_run_step(dbos: DBOS) -> None:
    calls = 0

    def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 2:
            raise RetryableError("fail")
        return "ok"

    options: Any = {
        "durable_retries": True,
        "retries_allowed": True,
        "interval_seconds": 0,
        "max_attempts": 3,
    }

    @DBOS.workflow()
    def workflow() -> Tuple[str, int]:
        result = DBOS.run_step(options, flaky)
        reservation = DBOS.reserve_step()
        with pytest.raises(DBOSException, match="durable_retries"):
            reservation.run(options, flaky)
        return result, reservation.step_id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert workflow() == ("ok", 6)
    assert calls == 2
    assert [s[0] for s in journal(wfid)] == [1, 2, 3]


@pytest.mark.asyncio
async def test_durable_retries_run_step_async(dbos: DBOS) -> None:
    calls = 0

    async def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 2:
            raise RetryableError("fail")
        return "ok"

    options: Any = {
        "durable_retries": True,
        "retries_allowed": True,
        "interval_seconds": 0,
        "max_attempts": 2,
    }

    @DBOS.workflow()
    async def workflow() -> Tuple[str, int]:
        result = await DBOS.run_step_async(options, flaky)
        return result, DBOS.reserve_step().step_id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert await workflow() == ("ok", 4)
    assert [s[0] for s in await asyncio.to_thread(journal, wfid)] == [1, 2, 3]


def test_durable_retries_need_an_attempt(dbos: DBOS) -> None:
    with pytest.raises(DBOSException, match="at least one attempt"):

        @DBOS.step(durable_retries=True, retries_allowed=True, max_attempts=0)
        def never() -> None:
            pass


@pytest.mark.parametrize("retries_allowed", [None, False])
def test_durable_retries_require_retries_allowed(
    dbos: DBOS, retries_allowed: Optional[bool]
) -> None:
    flags: Any = {"durable_retries": True}
    if retries_allowed is not None:
        flags["retries_allowed"] = retries_allowed

    with pytest.raises(DBOSException, match="retries_allowed=True"):

        @DBOS.step(**flags)
        def decorated() -> None:
            pass

    calls = 0

    def step() -> None:
        nonlocal calls
        calls += 1

    @DBOS.workflow()
    def workflow() -> None:
        DBOS.run_step(flags, step)

    with pytest.raises(DBOSException, match="retries_allowed=True"):
        workflow()
    assert calls == 0


@pytest.mark.asyncio
async def test_durable_retries_async_stay_off_event_loop(
    dbos: DBOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    sys_db = dbos._sys_db
    on_loop: List[str] = []

    def off_loop(name: str) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        on_loop.append(name)

    for method in (
        "check_operation_execution",
        "record_operation_result",
        "record_step_retry",
    ):
        original = getattr(sys_db, method)

        def guarded(
            *args: Any, _name: str = method, _orig: Any = original, **kwargs: Any
        ) -> Any:
            off_loop(_name)
            return _orig(*args, **kwargs)

        monkeypatch.setattr(sys_db, method, guarded)

    calls = 0

    async def should_retry(e: BaseException) -> bool:
        return not isinstance(e, FatalError)

    @DBOS.step(
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=3,
        should_retry=should_retry,
    )
    async def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RetryableError("transient")
        return "ok"

    @DBOS.step(
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=2,
    )
    async def broken() -> None:
        raise RetryableError("down")

    @DBOS.workflow()
    async def workflow() -> str:
        result = await flaky()
        try:
            await broken()
        except DBOSMaxStepRetriesExceeded:
            pass
        return result

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert await workflow() == "ok"
    replayed = await asyncio.to_thread(
        lambda: reexecute_workflow_by_id(dbos, wfid).get_result()
    )
    assert replayed == "ok"
    assert calls == 2
    assert on_loop == []


@pytest.mark.parametrize("kind", ["keyword", "lock"])
@pytest.mark.parametrize("max_attempts", [1, 3])
def test_durable_retries_unserializable_error_fails_fast(
    dbos: DBOS, kind: str, max_attempts: int
) -> None:
    calls = 0

    @DBOS.step(
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=max_attempts,
    )
    def step() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise make_error(kind)
        return "ok"

    @DBOS.workflow()
    def workflow() -> str:
        return step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(DBOSUnserializableStepError) as excinfo:
            workflow()
    # The live error names the attempt and the offending exception, and chains it.
    message = str(excinfo.value)
    assert "step ID 1" in message and f"attempt 1 of {max_attempts}" in message
    assert ("KeywordOnlyError" if kind == "keyword" else "LockHoldingError") in message
    assert isinstance(excinfo.value.__cause__, (KeywordOnlyError, LockHoldingError))
    assert calls == 1
    steps = DBOS.list_workflow_steps(wfid)
    assert [s["function_id"] for s in steps] == [1]
    assert isinstance(steps[0]["error"], DBOSUnserializableStepError)

    # Replay re-raises the recorded error without running the step again.
    with pytest.raises(DBOSUnserializableStepError):
        reexecute_workflow_by_id(dbos, wfid).get_result()
    assert calls == 1


@pytest.mark.asyncio
async def test_durable_retries_unserializable_error_fails_fast_async(
    dbos: DBOS,
) -> None:
    calls = 0

    @DBOS.step(
        durable_retries=True, retries_allowed=True, interval_seconds=0, max_attempts=3
    )
    async def step() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise LockHoldingError("bad")
        return "ok"

    @DBOS.workflow()
    async def workflow() -> str:
        return await step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(DBOSUnserializableStepError):
            await workflow()
    assert calls == 1


def test_durable_retries_undecodable_recorded_error(dbos: DBOS) -> None:
    calls = 0

    @DBOS.step(
        durable_retries=True, retries_allowed=True, interval_seconds=0, max_attempts=3
    )
    def step() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RetryableError("transient")
        return "ok"

    @DBOS.workflow()
    def workflow() -> str:
        return step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert workflow() == "ok"

    # A recorded exception that no longer decodes, as after its class changed.
    oo = SystemSchema.operation_outputs
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(oo)
            .where(oo.c.workflow_uuid == wfid, oo.c.function_id == 1)
            .values(error=dbos._serializer.serialize(KeywordOnlyError("x", code=1)))
        )
    with pytest.raises(
        DBOSUnserializableStepError, match="can no longer be deserialized"
    ):
        reexecute_workflow_by_id(dbos, wfid).get_result()
    assert calls == 2

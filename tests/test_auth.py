import asyncio
import inspect
import uuid
from typing import List, Optional

import pytest

# Public API
from dbos import DBOS, DBOSContextSetAuth, SetWorkflowID
from dbos._error import DBOSNotAuthorizedError
from dbos._sys_db import WorkflowStatusString
from tests.conftest import retry_until_success, set_workflow_status


def test_roles_recovery(dbos: DBOS) -> None:

    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    def workflow() -> None:
        assert DBOS.authenticated_roles == ["user", "admin"]
        assert DBOS.authenticated_user == "admin"
        assert DBOS.assumed_role == "admin"

    with DBOSContextSetAuth("admin", ["user", "admin"]):
        handle = DBOS.start_workflow(workflow)

    assert handle.get_result() is None

    assert handle.get_status().authenticated_user == "admin"
    assert [w.workflow_id for w in DBOS.list_workflows(user="admin")] == [
        handle.workflow_id
    ]
    assert DBOS.list_workflows(user="notadmin") == []

    # Recover the workflow, verify roles are set right
    set_workflow_status(dbos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    recovery_handle = recovery_handles[0]
    assert recovery_handle.get_result() is None


@pytest.mark.asyncio
async def test_roles_recovery_async(dbos: DBOS) -> None:

    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    async def workflow() -> None:
        assert DBOS.authenticated_roles == ["user", "admin"]
        assert DBOS.authenticated_user == "admin"
        assert DBOS.assumed_role == "admin"

    with DBOSContextSetAuth("admin", ["user", "admin"]):
        handle = await DBOS.start_workflow_async(workflow)

    await handle.get_result()

    # Recover the workflow, verify roles are set right
    set_workflow_status(dbos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    recovery_handle = recovery_handles[0]
    assert recovery_handle.get_result() is None


def test_roles_denied_start_workflow(dbos: DBOS) -> None:
    # A workflow whose persisted auth context does not satisfy its required roles
    # must finalize as ERROR, not stay stuck PENDING (issue #743).
    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    def workflow() -> None:
        return None

    with DBOSContextSetAuth("bob", ["reader"]):
        handle = DBOS.start_workflow(workflow)

    with pytest.raises(DBOSNotAuthorizedError):
        handle.get_result()

    status = DBOS.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status.status == WorkflowStatusString.ERROR.value


def test_roles_denied_queue(dbos: DBOS) -> None:
    # The dequeue path must also finalize a role-denied workflow as ERROR rather
    # than leaving it PENDING to be redequeued forever (issue #743).
    queue = DBOS.register_queue("test_roles_denied_queue")

    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    def workflow() -> None:
        return None

    with DBOSContextSetAuth("bob", ["reader"]):
        handle = queue.enqueue(workflow)

    with pytest.raises(DBOSNotAuthorizedError):
        handle.get_result()

    status = DBOS.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status.status == WorkflowStatusString.ERROR.value


def test_roles_denied_queue_no_auth_context(dbos: DBOS) -> None:
    # A role-gated workflow enqueued with no auth context at all (e.g. a SQL
    # enqueue that never set authenticated_roles) must finalize as ERROR rather
    # than stay PENDING (issue #743). Exercises the other raise branch in
    # check_required_roles (no authentication information).
    queue = DBOS.register_queue("test_roles_denied_queue_no_auth_context")

    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    def workflow() -> None:
        return None

    handle = queue.enqueue(workflow)

    with pytest.raises(DBOSNotAuthorizedError):
        handle.get_result()

    status = DBOS.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status.status == WorkflowStatusString.ERROR.value


def test_roles_denied_recovery(dbos: DBOS) -> None:
    # A role-denied workflow that is recovered must finalize as ERROR instead of
    # bouncing back to PENDING on every recovery attempt (issue #743).
    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    def workflow() -> None:
        return None

    with DBOSContextSetAuth("bob", ["reader"]):
        handle = DBOS.start_workflow(workflow)
    with pytest.raises(DBOSNotAuthorizedError):
        handle.get_result()

    # Reset to PENDING and recover; the role check should fail it again to ERROR.
    set_workflow_status(dbos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    with pytest.raises(DBOSNotAuthorizedError):
        recovery_handles[0].get_result()

    status = retry_until_success(
        lambda: _require_terminal(dbos, handle.workflow_id), interval=0.2
    )
    assert status == WorkflowStatusString.ERROR.value


def _require_terminal(dbos: DBOS, workflow_id: str) -> str:
    status = DBOS.get_workflow_status(workflow_id)
    assert status is not None
    assert status.status in (
        WorkflowStatusString.SUCCESS.value,
        WorkflowStatusString.ERROR.value,
    )
    return status.status


def test_roles_denied_queue_recovery(dbos: DBOS) -> None:
    # The QUEUE + RECOVERY combination (issue #743): when a role-denied queued
    # workflow is recovered, _recover_workflow takes the queue branch -- it
    # returns the row to the queue instead of running it directly. The queue must
    # then re-dispatch it and the dequeue path must finalize it as ERROR, rather
    # than bouncing it back to PENDING and redequeueing it forever.
    queue = DBOS.register_queue("test_roles_denied_queue_recovery")

    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    def workflow() -> None:
        return None

    with DBOSContextSetAuth("bob", ["reader"]):
        handle = queue.enqueue(workflow)
    with pytest.raises(DBOSNotAuthorizedError):
        handle.get_result()

    # Reset to PENDING (queue_name is preserved) and recover. Because the row is
    # queued, recovery returns it to the queue rather than executing it directly.
    set_workflow_status(dbos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    with pytest.raises(DBOSNotAuthorizedError):
        recovery_handles[0].get_result()

    status = retry_until_success(
        lambda: _require_terminal(dbos, handle.workflow_id), interval=0.2
    )
    assert status == WorkflowStatusString.ERROR.value


@pytest.mark.asyncio
async def test_roles_denied_async(dbos: DBOS) -> None:
    # Same as test_roles_denied_start_workflow, for the async execution path.
    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    async def workflow() -> None:
        return None

    with DBOSContextSetAuth("bob", ["reader"]):
        handle = await DBOS.start_workflow_async(workflow)

    with pytest.raises(DBOSNotAuthorizedError):
        await handle.get_result()

    status = await DBOS.get_workflow_status_async(handle.workflow_id)
    assert status is not None
    assert status.status == WorkflowStatusString.ERROR.value


@pytest.mark.asyncio
async def test_required_roles_async_functions_and_decorator_orders(dbos: DBOS) -> None:
    @DBOS.workflow()
    @DBOS.required_roles(["admin"])
    async def wf_inner_roles(value: str) -> str:
        await asyncio.sleep(0)
        assert DBOS.assumed_role == "admin"
        return value

    @DBOS.required_roles(["admin"])
    @DBOS.workflow()
    async def wf_outer_roles(value: str) -> str:
        await asyncio.sleep(0)
        assert DBOS.assumed_role == "admin"
        return value

    @DBOS.step()
    @DBOS.required_roles(["editor"])
    async def step_inner_roles() -> Optional[str]:
        await asyncio.sleep(0)
        return DBOS.assumed_role

    @DBOS.required_roles(["viewer"])
    @DBOS.step()
    async def step_outer_roles() -> Optional[str]:
        await asyncio.sleep(0)
        return DBOS.assumed_role

    @DBOS.required_roles(["helper"])
    async def async_helper() -> Optional[str]:
        await asyncio.sleep(0)
        return DBOS.assumed_role

    assert inspect.iscoroutinefunction(wf_inner_roles)
    assert inspect.iscoroutinefunction(wf_outer_roles)
    assert inspect.iscoroutinefunction(step_inner_roles)
    assert inspect.iscoroutinefunction(step_outer_roles)
    assert inspect.iscoroutinefunction(async_helper)

    with pytest.raises(DBOSNotAuthorizedError):
        await async_helper()

    with DBOSContextSetAuth("alice", ["admin", "editor", "viewer", "helper"]):
        assert await async_helper() == "helper"
        assert DBOS.assumed_role is None

        wfid_inner = str(uuid.uuid4())
        with SetWorkflowID(wfid_inner):
            assert await wf_inner_roles("inner") == "inner"
        status_inner = await DBOS.get_workflow_status_async(wfid_inner)
        assert status_inner is not None and status_inner.assumed_role == "admin"

        wfid_outer = str(uuid.uuid4())
        with SetWorkflowID(wfid_outer):
            assert await wf_outer_roles("outer") == "outer"
        status_outer = await DBOS.get_workflow_status_async(wfid_outer)
        assert status_outer is not None and status_outer.assumed_role == "admin"

        h1 = await DBOS.start_workflow_async(wf_inner_roles, "h1")
        assert await h1.get_result() == "h1"

        h2 = await DBOS.start_workflow_async(wf_outer_roles, "h2")
        assert await h2.get_result() == "h2"

        @DBOS.workflow()
        async def step_caller() -> List[Optional[str]]:
            return [await step_inner_roles(), await step_outer_roles()]

        assert await step_caller() == ["editor", "viewer"]


@pytest.mark.asyncio
async def test_required_roles_async_concurrent_isolation(dbos: DBOS) -> None:
    @DBOS.required_roles(["admin"])
    async def run_as_admin() -> List[Optional[str]]:
        before = DBOS.assumed_role
        await asyncio.sleep(0.03)
        after = DBOS.assumed_role
        return [before, after]

    @DBOS.required_roles(["guest"])
    async def run_as_guest() -> List[Optional[str]]:
        before = DBOS.assumed_role
        await asyncio.sleep(0.01)
        after = DBOS.assumed_role
        return [before, after]

    @DBOS.workflow()
    async def parent() -> List[List[Optional[str]]]:
        # guest finishes before admin (out-of-order exit relative to entry)
        res_admin, res_guest = await asyncio.gather(run_as_admin(), run_as_guest())
        return [res_admin, res_guest, [DBOS.assumed_role]]

    with DBOSContextSetAuth("alice", ["admin", "guest"]):
        out = await (await DBOS.start_workflow_async(parent)).get_result()

    assert out == [["admin", "admin"], ["guest", "guest"], [None]]

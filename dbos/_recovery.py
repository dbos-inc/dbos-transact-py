import threading
from typing import TYPE_CHECKING, List, Optional

from dbos._context import UseLogAttributes
from dbos._shard_keys import bind_shard_keys
from dbos._utils import INTERNAL_QUEUE_NAME, GlobalParams

from ._sys_db import GetPendingWorkflowsOutput

if TYPE_CHECKING:
    from ._dbos import DBOS

# Stays under bind-parameter limits (SQLite caps at 32766, libpq at 65535).
RECOVERY_BATCH_SIZE = 4096


def _recover_workflows(
    dbos: "DBOS",
    workflows: List[GetPendingWorkflowsOutput],
    executor_ids: List[str],
    stop_event: Optional[threading.Event] = None,
) -> List[GetPendingWorkflowsOutput]:
    """Make pending workflows eligible for execution again; return those this call re-enqueued.

    Recovery re-enqueues rather than executing directly, so that every recovered
    workflow starts through the queue's atomic ENQUEUED->PENDING dequeue. That
    handoff admits exactly one runner, which makes duplicate recovery requests
    idempotent.
    """
    sys_db = dbos._sys_db
    recovered: List[GetPendingWorkflowsOutput] = []
    for start in range(0, len(workflows), RECOVERY_BATCH_SIZE):
        if stop_event is not None and stop_event.is_set():
            break
        batch = workflows[start : start + RECOVERY_BATCH_SIZE]
        if not sys_db.sharded and len(batch) > 1:
            try:
                ids = sys_db.reenqueue_batch_for_recovery(
                    [w.workflow_id for w in batch], executor_ids, INTERNAL_QUEUE_NAME
                )
                recovered.extend(w for w in batch if w.workflow_id in ids)
                continue
            except Exception as e:
                dbos.logger.warning(
                    "Failed to recover a batch of %d workflows, retrying individually",
                    len(batch),
                    exc_info=e,
                )

        for workflow in batch:
            if stop_event is not None and stop_event.is_set():
                return recovered
            try:
                with bind_shard_keys({workflow.workflow_id: workflow.shard_key}):
                    if sys_db.reenqueue_for_recovery(
                        workflow.workflow_id, executor_ids, INTERNAL_QUEUE_NAME
                    ):
                        recovered.append(workflow)
            except Exception as e:
                with UseLogAttributes(workflow_id=workflow.workflow_id):
                    dbos.logger.error(
                        f"Exception encountered when recovering workflow {workflow.workflow_id}:",
                        exc_info=e,
                    )
    return recovered


def startup_recovery_thread(
    dbos: "DBOS", pending_workflows: List[GetPendingWorkflowsOutput]
) -> None:
    """Attempt to recover local pending workflows on startup using a background thread."""
    stop_event = threading.Event()
    dbos.background_thread_stop_events.append(stop_event)
    _recover_workflows(dbos, pending_workflows, [GlobalParams.executor_id], stop_event)


def recover_executor_workflows(
    dbos: "DBOS", executor_ids: List[str]
) -> List[GetPendingWorkflowsOutput]:
    """Re-enqueue the executors' PENDING workflows and return those re-enqueued."""
    recovered: List[GetPendingWorkflowsOutput] = []
    for executor_id in executor_ids:
        pending_workflows = dbos._sys_db.get_pending_workflows(executor_id)
        reenqueued = _recover_workflows(dbos, pending_workflows, executor_ids)
        recovered.extend(reenqueued)
        dbos.logger.info(
            f"Recovering {len(reenqueued)} workflows for executor {executor_id}"
        )
    return recovered

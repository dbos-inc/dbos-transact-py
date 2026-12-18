"""Options and status-row construction for enqueueing a workflow from options.

Shared by DBOSClient.enqueue, which enqueues from outside an application, and
DBOS.enqueue_workflow_with_options, which enqueues from inside one. Both build
the same ENQUEUED row from the same options, so a workflow enqueued either way
is indistinguishable to the executor that eventually runs it.
"""

import json
import time
from typing import TYPE_CHECKING, Any, Dict, Optional, TypedDict

from dbos._context import (
    OTEL_CARRIER_ATTRIBUTE,
    DuplicationPolicy,
    MaxPriority,
    MinPriority,
    WorkflowIDReusePolicy,
    inject_trace_context,
    validate_workflow_id,
    validate_workflow_id_reuse_policy,
)
from dbos._error import DBOSException, DBOSQueueDeduplicatedError
from dbos._serialization import Serializer, WorkflowSerializationFormat, serialize_args
from dbos._shard_keys import validate_shard_key
from dbos._sys_db import WorkflowStatusInternal, WorkflowStatusString
from dbos._utils import duration_to_ms, generate_uuid

if TYPE_CHECKING:
    from opentelemetry.context import Context as OtelContext

    from dbos._sys_db import SystemDatabase
else:
    # EnqueueOptions is public, so its annotations must stay resolvable at runtime for
    # get_type_hints()/pydantic without importing the optional opentelemetry package.
    OtelContext = Any


# Required EnqueueOptions fields
class _EnqueueOptionsRequired(TypedDict):
    workflow_name: str
    queue_name: str


# Optional EnqueueOptions fields
class EnqueueOptions(_EnqueueOptionsRequired, total=False):
    workflow_id: str
    # On a workflow_id already in use: "return-existing" (default) attaches to it; "reject" raises DBOSWorkflowIDInUseError.
    workflow_id_reuse_policy: WorkflowIDReusePolicy
    app_version: str
    workflow_timeout: float
    delay_seconds: float
    # Unique across the whole queue, including all of its partitions.
    deduplication_id: str
    # How to react to a collision on deduplication_id, in any partition. "reject" (the default) raises
    # DBOSQueueDeduplicatedError; "return-existing" returns a handle to the workflow
    # already holding the ID, discarding these arguments. Requires deduplication_id.
    duplication_policy: DuplicationPolicy
    priority: int
    queue_partition_key: str
    authenticated_user: str
    authenticated_roles: list[str]
    serialization_type: WorkflowSerializationFormat
    class_name: str
    instance_name: str
    # The durable object to run the workflow method on; given together, never with class_name or instance_name.
    object_name: str
    object_id: str
    attributes: Dict[str, Any]
    # Owning application. Unset defaults to the caller's name.
    application_name: Optional[str]
    # Parents the enqueued workflow's span to this OpenTelemetry context, so it joins
    # this trace when it runs. The client-side PropagateOtelContext.
    otel_context: "OtelContext"
    # The shard key the workflow lives under; required on a sharded system database.
    shard_key: str


def validate_duplication_policy(
    duplication_policy: Optional[DuplicationPolicy],
    queue_name: Optional[str],
    deduplication_id: Optional[str],
) -> None:
    """Reject a 'return-existing' enqueue that has no deduplication ID to attach to."""
    if duplication_policy is None or duplication_policy == "reject":
        return
    if duplication_policy != "return-existing":
        raise DBOSException(
            f"Invalid duplication_policy {duplication_policy}. "
            "Must be either 'reject' or 'return-existing'."
        )
    if queue_name is None:
        raise DBOSException(
            "duplication_policy 'return-existing' requires a queue. It is only "
            "supported when enqueueing a workflow onto a queue."
        )
    if deduplication_id is None:
        raise DBOSException(
            "duplication_policy 'return-existing' requires a deduplication_id."
        )


def validate_enqueue_options(options: EnqueueOptions) -> None:
    priority = options.get("priority")
    if priority is not None and (priority < MinPriority or priority > MaxPriority):
        raise DBOSException(
            f"Invalid priority {priority}. Priority must be between {MinPriority}~{MaxPriority}."
        )
    workflow_timeout = options.get("workflow_timeout")
    if workflow_timeout is not None and not workflow_timeout > 0:
        raise DBOSException(
            f"Invalid workflow timeout {workflow_timeout}. Timeouts must be positive."
        )
    workflow_id = options.get("workflow_id")
    if workflow_id is not None:
        validate_workflow_id(workflow_id)
    validate_workflow_id_reuse_policy(options.get("workflow_id_reuse_policy"))
    validate_shard_key(options.get("shard_key"))
    validate_duplication_policy(
        options.get("duplication_policy"),
        options.get("queue_name"),
        options.get("deduplication_id"),
    )
    validate_object_options(
        options.get("object_name"),
        options.get("object_id"),
        options.get("class_name"),
        options.get("instance_name"),
    )


def validate_object_options(
    object_name: Optional[str],
    object_id: Optional[str],
    class_name: Optional[str],
    instance_name: Optional[str],
) -> None:
    """Require a durable object's name and ID together, and never with a class or instance."""
    if object_name is None and object_id is None:
        return
    if object_name is None or object_id is None:
        raise DBOSException("object_name and object_id must be given together")
    if object_name == "" or object_id == "":
        raise DBOSException("object_name and object_id cannot be empty")
    if class_name is not None or instance_name is not None:
        raise DBOSException(
            "object_name and object_id cannot be combined with class_name or instance_name"
        )


def attributes_with_otel_context(
    attributes: Optional[Dict[str, Any]], otel_context: "Optional[OtelContext]"
) -> Optional[Dict[str, Any]]:
    """Fold an otel_context option into the workflow's persisted attributes.

    The client-side counterpart of PropagateOtelContext. Records nothing when there is
    no valid context to propagate, and wins over a hand-written carrier in attributes.
    Only the W3C trace context travels, not baggage.
    """
    if otel_context is None:
        return attributes
    carrier = inject_trace_context(otel_context)
    if not carrier:
        return attributes
    merged = dict(attributes) if attributes else {}
    merged[OTEL_CARRIER_ATTRIBUTE] = carrier
    return merged


def build_enqueue_status(
    options: EnqueueOptions,
    serializer: Serializer,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> tuple[str, WorkflowStatusInternal]:
    """Build (without persisting) the ENQUEUED row described by these options.

    Fields DBOS-internal callers own (parent linkage, app id) are left unset here
    and stamped by the caller.
    """
    validate_enqueue_options(options)
    workflow_name = options["workflow_name"]
    queue_name = options["queue_name"]

    workflow_id = options.get("workflow_id")
    if workflow_id is None:
        workflow_id = generate_uuid()
    workflow_timeout = options.get("workflow_timeout", None)
    delay_seconds = options.get("delay_seconds", None)
    delay_until_epoch_ms: Optional[int] = (
        int((time.time() + delay_seconds) * 1000) if delay_seconds is not None else None
    )

    authenticated_user = options.get("authenticated_user")
    authenticated_roles = (
        json.dumps(options.get("authenticated_roles"))
        if options.get("authenticated_roles")
        else None
    )

    inputs, serialization = serialize_args(
        args,
        kwargs,
        options.get("serialization_type"),
        serializer,
    )

    attributes = attributes_with_otel_context(
        options.get("attributes"), options.get("otel_context")
    )

    status: WorkflowStatusInternal = {
        "workflow_uuid": workflow_id,
        "status": (
            WorkflowStatusString.DELAYED.value
            if delay_until_epoch_ms is not None
            else WorkflowStatusString.ENQUEUED.value
        ),
        "name": workflow_name,
        "class_name": options.get("class_name"),
        "queue_name": queue_name,
        "app_version": options.get("app_version"),
        "config_name": options.get("instance_name"),
        "authenticated_user": authenticated_user,
        "assumed_role": None,
        "authenticated_roles": authenticated_roles,
        "created_at": None,
        "updated_at": None,
        "executor_id": None,
        "recovery_attempts": None,
        "app_id": None,
        "workflow_timeout_ms": (
            duration_to_ms(workflow_timeout) if workflow_timeout is not None else None
        ),
        "workflow_deadline_epoch_ms": None,
        "deduplication_id": options.get("deduplication_id", None),
        "priority": (
            options.get("priority", 0)
            if options.get("priority", None) is not None
            else 0
        ),
        "inputs": inputs,
        "serialization": serialization,
        "queue_partition_key": options.get("queue_partition_key", None),
        "forked_from": None,
        "parent_workflow_id": None,
        "started_at_epoch_ms": None,
        "delay_until_epoch_ms": delay_until_epoch_ms,
        "attributes": attributes,
        "schedule_name": None,
        # Set only by the debouncer via _enqueue_debounced, never from options.
        "debounce_deadline_epoch_ms": None,
        "is_debounced": False,
        "application_name": options.get("application_name"),
        "shard_key": options.get("shard_key"),
        "object_name": options.get("object_name"),
        "object_id": options.get("object_id"),
    }
    return workflow_id, status


def insert_enqueue_status(
    sys_db: "SystemDatabase",
    status: WorkflowStatusInternal,
    options: EnqueueOptions,
    creator_xid: Optional[str],
) -> str:
    """Persist the row and return the ID of the enqueued workflow, which is the one
    holding the deduplication ID when the options ask to attach to it."""
    return_existing = options.get("duplication_policy") == "return-existing"
    while True:
        try:
            sys_db.init_workflow(
                status,
                creator_xid=creator_xid,
                reuse_policy=options.get("workflow_id_reuse_policy"),
            )
            return status["workflow_uuid"]
        except DBOSQueueDeduplicatedError:
            if not return_existing:
                raise
            queue_name, dedup_id = (
                status["queue_name"],
                status["deduplication_id"],
            )
            assert queue_name is not None and dedup_id is not None
            existing_id = sys_db.get_deduplicated_workflow(queue_name, dedup_id)
            if existing_id is not None:
                return existing_id
            # The holder released the deduplication ID between our insert and this
            # lookup (it completed or was cancelled), so retry to claim the slot.

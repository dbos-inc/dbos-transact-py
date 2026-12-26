import asyncio
import contextvars
import datetime
import functools
import hashlib
import json
import random
import sys
import threading
import time
import weakref
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    Collection,
    Dict,
    Generator,
    List,
    Literal,
    Optional,
    Sequence,
    Set,
    Tuple,
    TypedDict,
    TypeVar,
    Union,
    cast,
)

import sqlalchemy as sa
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from dbos._debug_trigger import DebugTriggers
from dbos._utils import (
    INTERNAL_QUEUE_NAME,
    LoopAwareEvent,
    PollingLimiter,
    generate_uuid,
    retriable_postgres_exception,
    retriable_sqlite_exception,
    serialization_failure,
    sqlite_has_subsec,
    sqlstate,
)

from ._context import (
    DBOSContext,
    EnterDBOSStepCtx,
    WorkflowIDReusePolicy,
    current_owner_xid,
    get_local_dbos_context,
    validate_workflow_attributes,
)
from ._dbos_config import (
    _validate_idle_transaction_timeout_sec,
    _validate_observability_query_timeout_sec,
)
from ._error import (
    DBOSAwaitedWorkflowCancelledError,
    DBOSAwaitedWorkflowMaxRecoveryAttemptsExceeded,
    DBOSConflictingWorkflowError,
    DBOSException,
    DBOSInitializationError,
    DBOSNonExistentWorkflowError,
    DBOSNonExistentWorkflowsError,
    DBOSQueryTimeoutError,
    DBOSQueueDeduplicatedError,
    DBOSStepNondeterminismError,
    DBOSUnexpectedStepError,
    DBOSWorkflowCancelledError,
    DBOSWorkflowConflictIDError,
    DBOSWorkflowIDInUseError,
)
from ._logger import dbos_logger
from ._outcome import NoResult
from ._pg_driver import prepare_engine
from ._schemas import SCHEMA_PLACEHOLDER
from ._schemas.system_database import SystemSchema
from ._serialization import (
    DBOSDefaultSerializer,
    DBOSPortableJSON,
    Serializer,
    WorkflowInputs,
    WorkflowSerializationFormat,
    deserialize_exception,
    deserialize_value,
    safe_deserialize,
    serialize_exception,
    serialize_value,
    serialize_value_as,
)
from ._shard_keys import bind_shard_keys, bound_shard_key

if TYPE_CHECKING:
    from ._enterprise import Suspend
    from ._queue import Queue, QueueRateLimit

_MAX_BIGINT = 2**63 - 1


def advisory_lock_key(name: str) -> int:
    """A bigint advisory lock key: the leading 8 bytes of name's SHA-256, big-endian signed."""
    return int.from_bytes(
        hashlib.sha256(name.encode()).digest()[:8], "big", signed=True
    )


def lock_name(*parts: Optional[str]) -> str:
    """A lock's name, serialized as JSON.stringify does so workers in every language share it."""
    return json.dumps(list(parts), separators=(",", ":"), ensure_ascii=False)


def queue_from_db_row(
    row: sa.Row[Any],
    client_system_database: Optional["SystemDatabase"] = None,
) -> "Queue":
    """Build a Queue from a queues-table row."""
    from ._queue import _INTERNAL_QUEUE_CONSTRUCTION, Queue

    m = row._mapping
    limiter: Optional["QueueRateLimit"] = None
    if m["rate_limit_max"] is not None:
        limiter = {
            "limit": m["rate_limit_max"],
            "period": m["rate_limit_period_sec"],
        }
    partition_limiter: Optional["QueueRateLimit"] = None
    if m["partition_rate_limit_max"] is not None:
        partition_limiter = {
            "limit": m["partition_rate_limit_max"],
            "period": m["partition_rate_limit_period_sec"],
        }
    return Queue(
        m["name"],
        m["concurrency"],
        limiter,
        worker_concurrency=m["worker_concurrency"],
        partition_concurrency=m["partition_concurrency"],
        partition_worker_concurrency=m["partition_worker_concurrency"],
        partition_limiter=partition_limiter,
        polling_interval_sec=m["polling_interval_sec"],
        application_name=m["application_name"],
        database_backed_queue=True,
        client_system_database=client_system_database,
        token=_INTERNAL_QUEUE_CONSTRUCTION,
    )


class WorkflowStatusString(Enum):
    """Enumeration of values allowed for `WorkflowSatusInternal.status`."""

    PENDING = "PENDING"
    SUCCESS = "SUCCESS"
    ERROR = "ERROR"
    MAX_RECOVERY_ATTEMPTS_EXCEEDED = "MAX_RECOVERY_ATTEMPTS_EXCEEDED"
    CANCELLED = "CANCELLED"
    ENQUEUED = "ENQUEUED"
    DELAYED = "DELAYED"
    SUSPENDED = "SUSPENDED"


def workflow_is_active(status: str) -> bool:
    return (
        status == WorkflowStatusString.ENQUEUED.value
        or status == WorkflowStatusString.PENDING.value
        or status == WorkflowStatusString.DELAYED.value
        or status == WorkflowStatusString.SUSPENDED.value
    )


def rewindable_status(workflow_id: str, status: Optional[str]) -> str:
    """The status of a workflow that can be rewound. Refuses one that is missing
    (status None) or still running."""
    if status is None:
        raise DBOSNonExistentWorkflowError("target", workflow_id)
    if workflow_is_active(status):
        raise DBOSException(
            f"Cannot rewind {workflow_id} ({status}): only a workflow in a "
            "terminal state can be rewound, so cancel it first"
        )
    return status


def rewind_targets(
    workflow_ids: Sequence[str], start_steps: Sequence[int]
) -> Dict[str, int]:
    """Each workflow's start step for a batch rewind: once per workflow, its first
    listing winning, in ID order."""
    if len(workflow_ids) != len(start_steps):
        raise ValueError("workflow_ids and start_steps must have the same length")
    targets: Dict[str, int] = {}
    for workflow_id, start_step in zip(workflow_ids, start_steps):
        if start_step < 1:
            raise ValueError(f"start_step must be >= 1, got {start_step}")
        targets.setdefault(workflow_id, start_step)
    return dict(sorted(targets.items()))


# A workflow acting on itself would lose the ownership its step record needs, so refuse it.
def refuse_self_target(
    caller_workflow_id: Optional[str],
    workflow_ids: Collection[str],
    action: str,
    *,
    descendant: bool = False,
) -> None:
    if caller_workflow_id is None or caller_workflow_id not in workflow_ids:
        return
    if descendant:
        raise ValueError(
            f"Workflow {caller_workflow_id} cannot {action} itself: the cascade from "
            "an ancestor reaches it"
        )
    raise ValueError(f"Workflow {caller_workflow_id} cannot {action} itself")


WorkflowStatuses = Literal[
    "PENDING",
    "SUCCESS",
    "ERROR",
    "MAX_RECOVERY_ATTEMPTS_EXCEEDED",
    "CANCELLED",
    "ENQUEUED",
    "DELAYED",
    "SUSPENDED",
]

# The reason start_queued_workflows did not dequeue workflows: a limit with no room, or
# claim_lock when another worker held the claim's lock
DequeueStopReason = Literal[
    "worker_concurrency",
    "partition_worker_concurrency",
    "limiter",
    "partition_limiter",
    "concurrency",
    "partition_concurrency",
    "claim_lock",
]


class WorkflowStatus:
    # The workflow ID
    workflow_id: str
    # The workflow status. Must be one of DELAYED, ENQUEUED, PENDING, SUSPENDED, SUCCESS, ERROR, CANCELLED, or MAX_RECOVERY_ATTEMPTS_EXCEEDED
    status: WorkflowStatuses
    # The name of the workflow function
    name: str
    # The name of the workflow's class, if any
    class_name: Optional[str]
    # The name with which the workflow's class instance was configured, if any
    config_name: Optional[str]
    # The user who ran the workflow, if specified
    authenticated_user: Optional[str]
    # The role with which the workflow ran, if specified
    assumed_role: Optional[str]
    # All roles which the authenticated user could assume
    authenticated_roles: Optional[list[str]]
    # The deserialized workflow input object
    input: Optional[WorkflowInputs]
    # The workflow's output, if any
    output: Optional[Any] = None
    # The error the workflow threw, if any
    error: Optional[Exception] = None
    # Workflow start time, as a Unix epoch timestamp in ms
    created_at: Optional[int]
    # Last time the workflow status was updated, as a Unix epoch timestamp in ms
    updated_at: Optional[int]
    # If this workflow was enqueued, on which queue
    queue_name: Optional[str]
    # The executor to most recently execute this workflow
    executor_id: Optional[str]
    # The application version on which this workflow was started
    app_version: Optional[str]
    # The start-to-close timeout of the workflow in ms
    workflow_timeout_ms: Optional[int]
    # The deadline of a workflow, computed by adding its timeout to its start time.
    workflow_deadline_epoch_ms: Optional[int]
    # Unique ID for deduplication on a queue
    deduplication_id: Optional[str]
    # Priority of the workflow on the queue, starting from 1 ~ 2,147,483,647. Default 0 (highest priority).
    priority: Optional[int]
    # If this workflow is enqueued on a partitioned queue, its partition key
    queue_partition_key: Optional[str]
    # If this workflow was forked from another, that workflow's ID.
    forked_from: Optional[str]
    # Whether this workflow has been forked from by another workflow.
    was_forked_from: bool
    # If this workflow was started as a child of another workflow, that workflow's ID.
    parent_workflow_id: Optional[str]
    # The UNIX epoch timestamp at which the workflow was last dequeued, if it had been enqueued
    dequeued_at: Optional[int]
    # The UNIX epoch timestamp before which the workflow should not be dequeued
    delay_until_epoch_ms: Optional[int]
    # The UNIX epoch timestamp at which the workflow completed (SUCCESS, ERROR,
    # or CANCELLED). None if the workflow has not completed.
    completed_at: Optional[int]
    # Custom key-value attributes attached to the workflow at creation and
    # optionally updated afterward via update_workflow_attributes
    attributes: Optional[Dict[str, Any]]
    # If this workflow was enqueued by a named schedule, that schedule's name
    schedule_name: Optional[str]
    # Owning application; None if unclaimed, in which case any application may run it.
    application_name: Optional[str]
    # The durable object this workflow method runs on, if any
    object_name: Optional[str] = None
    object_id: Optional[str] = None
    # The shard key the workflow lives under; None on an unsharded database.
    shard_key: Optional[str] = None
    # The parent workflow's shard key; None on an unsharded database.
    parent_shard_key: Optional[str] = None

    # INTERNAL FIELDS

    # The ID of the application executing this workflow
    app_id: Optional[str]
    # The number of times this workflow's execution has been attempted
    recovery_attempts: Optional[int]
    # The format of input, output and error, set only when they were listed serialized
    serialization: Optional[str] = None


class WorkflowStatusInternal(TypedDict):
    workflow_uuid: str
    status: WorkflowStatuses
    name: str
    class_name: Optional[str]
    config_name: Optional[str]
    authenticated_user: Optional[str]
    assumed_role: Optional[str]
    authenticated_roles: Optional[str]  # JSON list of roles
    created_at: Optional[int]  # Unix epoch timestamp in ms
    updated_at: Optional[int]  # Unix epoch timestamp in ms
    queue_name: Optional[str]
    executor_id: Optional[str]
    app_version: Optional[str]
    app_id: Optional[str]
    recovery_attempts: Optional[int]
    workflow_timeout_ms: Optional[int]
    workflow_deadline_epoch_ms: Optional[int]
    deduplication_id: Optional[str]
    priority: int
    inputs: str
    queue_partition_key: Optional[str]
    forked_from: Optional[str]
    parent_workflow_id: Optional[str]
    started_at_epoch_ms: Optional[int]
    serialization: Optional[str]
    delay_until_epoch_ms: Optional[int]
    attributes: Optional[Dict[str, Any]]
    schedule_name: Optional[str]
    # Absolute cap (Unix epoch ms) beyond which bounces may not extend the delay; None if not debounced or no timeout.
    debounce_deadline_epoch_ms: Optional[int]
    # True if this workflow's dedup ID is a debounce key to clear on the DELAYED->ENQUEUED transition.
    is_debounced: bool
    # Owning application; None writes an unclaimed row.
    application_name: Optional[str]
    # Shard key the workflow lives under; None on an unsharded database.
    shard_key: Optional[str]
    # Durable object a workflow method runs on; None for every other workflow.
    object_name: Optional[str]
    object_id: Optional[str]


class EnqueueOptionsInternal(TypedDict):
    # Unique ID for deduplication on a queue
    deduplication_id: Optional[str]
    # Priority of the workflow on the queue, starting from 1 ~ 2,147,483,647. Default 0 (highest priority).
    priority: Optional[int]
    # On what version the workflow is enqueued. Current version if not specified.
    app_version: Optional[str]
    # If the workflow is enqueued on a partitioned queue, its partition key
    queue_partition_key: Optional[str]
    # The UNIX epoch timestamp before which the workflow should not be dequeued
    delay_until_epoch_ms: Optional[int]
    # Absolute cap (Unix epoch ms) beyond which bounces may not extend the delay; None if not debounced or no timeout.
    debounce_deadline_epoch_ms: Optional[int]
    # True if this workflow's dedup ID is a debounce key to clear on the DELAYED->ENQUEUED transition.
    is_debounced: bool
    # The application the workflow is enqueued for; None means the enqueuer's own.
    application_name: Optional[str]


class DebounceIdentity(TypedDict):
    """Where a debounced workflow runs; debounces coalesce only when all of it matches."""

    queue_partition_key: Optional[str]
    config_name: Optional[str]
    object_name: Optional[str]
    object_id: Optional[str]


class DebounceResult(TypedDict):
    # The winner's workflow ID if an existing debounced DELAYED workflow was extended; None if no bounce occurred.
    bounced_workflow_id: Optional[str]
    # The current holder of (queue_name, deduplication_id) when no bounce occurred, or None if the key is unheld.
    holder_workflow_id: Optional[str]
    # Whether the holder is itself a debounced workflow.
    holder_is_debounced: bool
    # The holder's workflow name; a mismatch with the caller's means a debounce-key collision between workflows.
    holder_workflow_name: Optional[str]
    # The holder's owning application; a mismatch means the collision is across applications.
    holder_application_name: Optional[str]
    # Whether the holder runs on the caller's partition, instance and object.
    holder_identity_matches: bool


class RecordedResult(TypedDict):
    output: Optional[str]  # Serialized
    error: Optional[str]  # Serialized
    serialization: Optional[str]
    child_workflow_id: Optional[str]
    # The key that child was recorded under; None on an unsharded database
    child_shard_key: Optional[str]


class OperationResultInternal(TypedDict):
    workflow_uuid: str
    function_id: int
    function_name: str
    output: Optional[str]  # Serialized
    error: Optional[str]  # Serialized
    serialization: Optional[str]
    started_at_epoch_ms: int
    # The child workflow this step started or attached to, if any.
    child_workflow_id: Optional[str]


class GetEventWorkflowContext(TypedDict):
    workflow_uuid: str
    function_id: int
    timeout_function_id: int


class GetPendingWorkflowsOutput:
    def __init__(self, *, workflow_id: str, shard_key: Optional[str] = None):
        self.workflow_id: str = workflow_id
        self.shard_key: Optional[str] = shard_key


class WorkflowSchedule(TypedDict):
    schedule_id: str
    schedule_name: str
    workflow_name: str
    workflow_class_name: Optional[str]
    schedule: str
    status: str
    context: Any
    last_fired_at: Optional[str]
    automatic_backfill: bool
    cron_timezone: Optional[str]  # IANA timezone name, stored as string in DB
    queue_name: Optional[str]
    # Owning application; None leaves it unclaimed. Writers may name another.
    application_name: Optional[str]
    # Shard key the schedule's workflows run under; None on an unsharded database.
    shard_key: Optional[str]
    # Durable object the scheduled method runs on; None for other workflows.
    object_name: Optional[str]
    object_id: Optional[str]
    # Partition key the schedule's runs are enqueued under.
    queue_partition_key: Optional[str]


class ClientScheduleInput(TypedDict, total=False):
    schedule_name: str
    workflow_name: str
    workflow_class_name: Optional[str]
    schedule: str
    context: Any
    automatic_backfill: bool
    cron_timezone: Optional[str]
    queue_name: Optional[str]
    # Owning application; unset falls back to the client's own.
    application_name: Optional[str]
    # Shard key the schedule's workflows run under; required on a sharded system database.
    shard_key: Optional[str]
    # Durable object the scheduled method runs on; given together, never with workflow_class_name.
    object_name: Optional[str]
    object_id: Optional[str]
    # Partition key the schedule's runs are enqueued under; requires queue_name.
    queue_partition_key: Optional[str]


class VersionInfo(TypedDict):
    version_id: str
    version_name: str
    version_timestamp: int
    created_at: int
    # Owning application; None if unclaimed.
    application_name: Optional[str]


# Workflows re-owned per transaction by a rename.
DEFAULT_RENAME_BATCH_SIZE = 10_000


class ApplicationRowCounts(TypedDict):
    """Rows a rename moved, by table."""

    queues: int
    schedules: int
    versions: int
    workflows: int
    steps: int
    object_state: int


class StepInfo(TypedDict):
    # The unique ID of the step in the workflow
    function_id: int
    # The (fully qualified) name of the step
    function_name: str
    # The step's output, if any
    output: Optional[Any]
    # The error the step threw, if any
    error: Optional[Exception]
    # If the step starts or retrieves the result of a workflow, its ID
    child_workflow_id: Optional[str]
    # That workflow's shard key; None on an unsharded database
    child_shard_key: Optional[str]
    # The Unix epoch timestamp at which this step started
    started_at_epoch_ms: Optional[int]
    # The Unix epoch timestamp at which this step completed
    completed_at_epoch_ms: Optional[int]


class SerializedStepInfo(StepInfo):
    # The format of output and error, which are the stored strings
    serialization: Optional[str]


_dbos_null_topic = "__null__topic__"
_dbos_stream_closed_sentinel = "__DBOS_STREAM_CLOSED__"

# LISTEN/NOTIFY channels; streams and workflow_events are pushed by run_notifier, while notifications fires from an in-transaction DB trigger so recv is never woken before its row commits.
_dbos_notifications_channel = "dbos_notifications_channel"
_dbos_workflow_events_channel = "dbos_workflow_events_channel"
_dbos_streams_channel = "dbos_streams_channel"

# Marks that a reader found nothing written at its offset. Not None, which is itself a valid stream value.
_no_stream_value = object()
_serialized_stream_closed_sentinel = DBOSPortableJSON.serialize(
    _dbos_stream_closed_sentinel
)


def is_stream_closed_sentinel(value: Any) -> bool:
    """Whether a stream value is the marker a closed stream ends with."""
    return isinstance(value, str) and value == _dbos_stream_closed_sentinel


def is_serialized_stream_closed_sentinel(
    serialized_value: Optional[str], serialization: Optional[str]
) -> bool:
    """Whether a serialized stream value is the marker a closed stream ends with; close_stream always writes it as portable JSON."""
    return (
        serialization == DBOSPortableJSON.name()
        and serialized_value == _serialized_stream_closed_sentinel
    )


@dataclass
class SendMessage:
    """A single message to send as part of a bulk send operation."""

    destination_id: str
    message: Any
    topic: Optional[str] = None
    idempotency_key: Optional[str] = None
    # The destination's shard key; required on a sharded system database.
    shard_key: Optional[str] = None


# A waiter's (workflow ID, topic or key, shard key) for the polling listener's checks.
WaiterComponents = Tuple[str, str, Optional[str]]

_SHARDED_RESET_REFUSED = (
    "Resetting a sharded system database is not supported, with or without truncate: "
    "drop or empty its schema through the router instead."
)


class KeySignal:
    """Fans one key's wake out to every waiter registered under it."""

    def __init__(self, components: WaiterComponents) -> None:
        self.components = components
        self._waiters: Set[LoopAwareEvent] = set()
        self._lock = threading.Lock()

    def set(self) -> None:
        with self._lock:
            waiters = list(self._waiters)
        # Signalled outside the lock, so a waiter's callbacks cannot deadlock against it.
        for event in waiters:
            event.set()

    def waiter_count(self) -> int:
        with self._lock:
            return len(self._waiters)


class ThreadSafeEventDict:
    """Waiters by key. Each waiter keeps its own event, so one waiter's wake or clear never affects another."""

    def __init__(self) -> None:
        self._dict: Dict[str, KeySignal] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> Optional[KeySignal]:
        with self._lock:
            return self._dict.get(key)

    def add(
        self,
        key: str,
        event: LoopAwareEvent,
        components: WaiterComponents,
    ) -> None:
        """Register event as a waiter on key."""
        with self._lock:
            signal = self._dict.get(key)
            if signal is None:
                signal = KeySignal(components)
                self._dict[key] = signal
            with signal._lock:
                signal._waiters.add(event)

    def pop(self, key: str, event: LoopAwareEvent) -> None:
        """Unregister one waiter, dropping the key with its last waiter."""
        with self._lock:
            signal = self._dict.get(key)
            if signal is None:
                dbos_logger.warning(f"Key {key} not found in event dictionary.")
                return
            with signal._lock:
                signal._waiters.discard(event)
                empty = not signal._waiters
            if empty:
                del self._dict[key]

    def snapshot(self) -> List[Tuple[str, WaiterComponents, KeySignal]]:
        """Return a snapshot of (key, components, signal) for every entry."""
        with self._lock:
            return [(key, s.components, s) for key, s in self._dict.items()]


# Return type of the recv/get_event setup phases: either a cached result
# (OAOO replay or value already available) or the registered event the
# caller must wait on.
EventSetupResult = Union[
    tuple[Literal[True], Any],
    tuple[Literal[False], LoopAwareEvent, float, str, int],
]


F = TypeVar("F", bound=Callable[..., Any])
T = TypeVar("T")


def db_retry(
    initial_backoff: float = 1.0,
    max_backoff: float = 60.0,
    *,
    sys_db: Optional["SystemDatabase"] = None,
) -> Callable[[F], F]:
    """
    If a workflow encounters a database connection issue while performing an operation,
    block the workflow and retry the operation until it reconnects and succeeds.

    In other words, if DBOS loses its database connection, everything pauses until the connection is recovered,
    trading off availability for correctness. Pool checkout timeouts use the same
    backoff, with no overall deadline. A system database created with
    retry_connection_errors=False opts out, raising connection errors instead.

    Args:
        sys_db (SystemDatabase): The system database whose retry setting applies, for call sites where it is not the first argument (closures within a method).
    """

    def decorator(func: F) -> F:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            db = sys_db if sys_db is not None else (args[0] if args else None)
            retries: int = 0
            backoff: float = initial_backoff
            while True:
                try:
                    return func(*args, **kwargs)
                except Exception as e:

                    # Determine if this is a retriable exception
                    postgres_retriable = retriable_postgres_exception(e)
                    # Pool exhaustion fails a connection checkout before any statement runs on it.
                    pool_retriable = isinstance(e, sa.exc.TimeoutError)
                    # The SQLite heuristic matches rendered error text, which can include program data, so only trust it on an actual SQLite database.
                    sqlite_retriable = getattr(
                        db, "_is_sqlite", True
                    ) and retriable_sqlite_exception(e)
                    # CockroachDB rolls back a transaction that loses a serialization race and expects the client to rerun it.
                    cockroach_retriable = getattr(
                        db, "_is_cockroach", False
                    ) and serialization_failure(e)
                    if (
                        not postgres_retriable
                        and not pool_retriable
                        and not sqlite_retriable
                        and not cockroach_retriable
                    ):
                        raise

                    # Connection-error and pool retries are optional; SQLite lock
                    # contention and CockroachDB conflicts are not connection errors and always retry.
                    if (postgres_retriable or pool_retriable) and not getattr(
                        db, "_retry_connection_errors", True
                    ):
                        raise

                    retries += 1
                    # Calculate backoff with jitter
                    actual_backoff: float = backoff * (0.5 + random.random())
                    if pool_retriable:
                        # Retried without limit, so say what to look at if it never clears.
                        dbos_logger.warning(
                            f"Database connection pool exhausted: {str(e)}. "
                            "If this persists, look for stalled or leaked connections or increase sys_db_pool_size. "
                            f"Retrying in {actual_backoff:.2f}s (attempt {retries})"
                        )
                    elif cockroach_retriable:
                        dbos_logger.warning(
                            f"Transaction lost a serialization conflict: {str(e)}. "
                            f"Retrying in {actual_backoff:.2f}s (attempt {retries})"
                        )
                    else:
                        dbos_logger.warning(
                            f"Database connection failed: {str(e)}. "
                            f"Retrying in {actual_backoff:.2f}s (attempt {retries})"
                        )
                    # Sleep with backoff
                    time.sleep(actual_backoff)
                    # Increase backoff for next attempt (exponential)
                    backoff = min(backoff * 2, max_backoff)

        return cast(F, wrapper)

    return decorator


# Fallback pool size for defaulting polling concurrency when the engine's is unknown (mirrors configure_db_engine_parameters).
DEFAULT_SYS_DB_POOL_SIZE = 20

# Interval for coalescing LISTEN/NOTIFY notifications off the write path; caps the rate of notifying commits regardless of write throughput.
DEFAULT_NOTIFICATION_COALESCE_SEC = 0.01

# Statement timeout for read-only introspection queries (workflow listings, aggregates, metrics).
# One of those scanning a huge table for minutes holds back xmin, which stalls autovacuum database-wide.
DEFAULT_OBSERVABILITY_QUERY_TIMEOUT_SEC = 30.0
# Bounds how long a frozen or unreachable client can hold system database locks.
DEFAULT_IDLE_TRANSACTION_TIMEOUT_SEC = 60.0


# Statuses at which a workflow is not yet complete; any other status has a result.
_NOT_COMPLETE_STATUSES = frozenset(
    {
        WorkflowStatusString.PENDING.value,
        WorkflowStatusString.ENQUEUED.value,
        WorkflowStatusString.DELAYED.value,
        WorkflowStatusString.SUSPENDED.value,
    }
)

# A workflow as the status watcher reads it: its ID and the shard key it lives under.
_WatchedWorkflow = Tuple[str, Optional[str]]


def result_suspend_key(workflow_id: str) -> str:
    """The suspend_key of a workflow SUSPENDED awaiting workflow_id's result."""
    return f"__dbos_result__:{workflow_id}"


# The suspend_key of a workflow SUSPENDED in wait_first on several workflows; any one's completion wakes it.
WAIT_FIRST_SUSPEND_KEY = "__dbos_wait_first__"


@dataclass(eq=False)
class _StatusWaiter:
    workflows: Tuple[_WatchedWorkflow, ...]
    future: "asyncio.Future[None]"

    def should_wake(self, statuses: Dict[_WatchedWorkflow, str]) -> bool:
        # Wake when any workflow is complete, or has no row: deleted, or under a shard
        # key the read didn't capture, which the waiter then checks in its own context.
        return any(
            (status := statuses.get(wf)) is None or status not in _NOT_COMPLETE_STATUSES
            for wf in self.workflows
        )


class _StatusWatcher:
    """Watches, for one event loop and polling interval, the workflows that async
    result waits are waiting on, with one status read per shard key per interval
    instead of one per waiter. A woken waiter re-checks the workflow itself, so the
    watcher only decides when to look, never what the result is."""

    def __init__(
        self,
        sys_db: "SystemDatabase",
        loop: asyncio.AbstractEventLoop,
        interval: float,
    ) -> None:
        self._sys_db = sys_db
        # Weak, so the watchers keyed by this loop don't keep it alive.
        self._loop = weakref.ref(loop)
        self._interval = interval
        self._waiters: Set[_StatusWaiter] = set()
        self._poller: Optional["asyncio.Task[None]"] = None

    def register(self, workflows: Tuple[_WatchedWorkflow, ...]) -> _StatusWaiter:
        waiter = _StatusWaiter(workflows, asyncio.get_running_loop().create_future())
        self._waiters.add(waiter)
        if self._poller is None or self._poller.done():
            # An empty context, so the poller doesn't run as part of the registering step.
            self._poller = contextvars.Context().run(asyncio.create_task, self._poll())
            self._poller.add_done_callback(self._poller_done)
        return waiter

    def unregister(self, waiter: _StatusWaiter) -> None:
        waiter.future.cancel()
        self._waiters.discard(waiter)
        if not self._waiters:
            # Stop now, not after one more sleep, so an idle poller can't outlive a loop
            # that is closed without cancelling its tasks, and drop this watcher so
            # watchers don't pile up per interval.
            if self._poller is not None:
                self._poller.cancel()
                self._poller = None
            self._sys_db._drop_status_watcher(self._loop, self._interval, self)

    def _wake(self, waiter: _StatusWaiter) -> None:
        if not waiter.future.done():
            waiter.future.set_result(None)

    def _poller_done(self, task: "asyncio.Task[None]") -> None:
        # A finished task references its loop, so keeping it would pin closed loops.
        if self._poller is task:
            self._poller = None
        # A poller that died would leave its waiters waiting forever: wake them, so each
        # checks for itself and re-registers, which starts a new poller.
        error = None if task.cancelled() else task.exception()
        if error is not None:
            dbos_logger.warning(f"Error in the workflow result poller: {error}")
        if task.cancelled() or error is not None:
            for waiter in list(self._waiters):
                self._wake(waiter)

    async def _poll(self) -> None:
        while self._waiters:
            await asyncio.sleep(self._interval)
            snapshot = list(self._waiters)
            if not snapshot:
                return
            workflows = {wf for waiter in snapshot for wf in waiter.workflows}
            statuses = await asyncio.to_thread(self._read, workflows)
            for waiter in snapshot:
                if waiter.should_wake(statuses):
                    self._wake(waiter)

    def _read(self, workflows: Set[_WatchedWorkflow]) -> Dict[_WatchedWorkflow, str]:
        """One read per shard key, each under its key's binding. A key whose read fails
        returns no statuses, so its waiters wake and check for themselves, raising or
        waiting exactly as an unbatched wait would."""
        by_key: Dict[Optional[str], List[str]] = {}
        for workflow_id, shard_key in workflows:
            by_key.setdefault(shard_key, []).append(workflow_id)
        statuses: Dict[_WatchedWorkflow, str] = {}
        for shard_key, workflow_ids in by_key.items():
            try:
                with bind_shard_keys({wfid: shard_key for wfid in workflow_ids}):
                    found = self._sys_db.get_workflow_status_values(workflow_ids)
            except Exception as e:
                dbos_logger.warning(f"Error polling status for workflow results: {e}")
                continue
            statuses.update(
                ((wfid, shard_key), status) for wfid, status in found.items()
            )
        return statuses


class SystemDatabase(ABC):

    # Tables this handle queries; a sharded subclass supplies copies that also declare shard_key.
    tables: type[SystemSchema] = SystemSchema
    # Whether this handle routes every statement by shard key.
    sharded: bool = False
    # Suspend mode (Transact Enterprise), installed by DBOS when it is on: recv and sleep
    # may park their workflow. Waking a parked recv is core: every send does it.
    suspend: Optional["Suspend"] = None
    # Set when workflow archiving is configured: every terminal transition queues its row.
    archive_completions: bool = False

    @staticmethod
    def create(
        system_database_url: str,
        engine_kwargs: Dict[str, Any],
        engine: Optional[sa.Engine],
        schema: Optional[str],
        serializer: Serializer,
        executor_id: Optional[str],
        use_listen_notify: bool = True,
        notification_listener_polling_interval_sec: float = 1.0,
        notification_coalesce_sec: float = DEFAULT_NOTIFICATION_COALESCE_SEC,
        polling_concurrency: Optional[int] = None,
        app_name: Optional[str] = None,
        retry_connection_errors: bool = True,
        observability_query_timeout_sec: Optional[float] = None,
        idle_transaction_timeout_sec: Optional[float] = None,
        sharding: bool = False,
    ) -> "SystemDatabase":
        """Factory method to create the appropriate SystemDatabase implementation based on URL."""
        if sharding:
            if system_database_url.startswith("sqlite"):
                raise DBOSInitializationError(
                    "A sharded system database must be Postgres-compatible, not SQLite."
                )
            from . import _enterprise

            return _enterprise.load(
                _enterprise.SHARDING.description
            ).ShardedSystemDatabase(
                system_database_url=system_database_url,
                engine_kwargs=engine_kwargs,
                engine=engine,
                schema=schema,
                serializer=serializer,
                executor_id=executor_id,
                notification_listener_polling_interval_sec=notification_listener_polling_interval_sec,
                polling_concurrency=polling_concurrency,
                app_name=app_name,
                retry_connection_errors=retry_connection_errors,
                observability_query_timeout_sec=observability_query_timeout_sec,
                idle_transaction_timeout_sec=idle_transaction_timeout_sec,
            )
        if system_database_url.startswith("sqlite"):
            from ._sys_db_sqlite import SQLiteSystemDatabase

            return SQLiteSystemDatabase(
                system_database_url=system_database_url,
                engine_kwargs=engine_kwargs,
                engine=engine,
                schema=schema,
                serializer=serializer,
                executor_id=executor_id,
                use_listen_notify=use_listen_notify,
                notification_listener_polling_interval_sec=notification_listener_polling_interval_sec,
                notification_coalesce_sec=notification_coalesce_sec,
                polling_concurrency=polling_concurrency,
                app_name=app_name,
                retry_connection_errors=retry_connection_errors,
                observability_query_timeout_sec=observability_query_timeout_sec,
                idle_transaction_timeout_sec=idle_transaction_timeout_sec,
            )
        else:
            from ._sys_db_postgres import PostgresSystemDatabase

            return PostgresSystemDatabase(
                system_database_url=system_database_url,
                engine_kwargs=engine_kwargs,
                engine=engine,
                schema=schema,
                serializer=serializer,
                executor_id=executor_id,
                use_listen_notify=use_listen_notify,
                notification_listener_polling_interval_sec=notification_listener_polling_interval_sec,
                notification_coalesce_sec=notification_coalesce_sec,
                polling_concurrency=polling_concurrency,
                app_name=app_name,
                retry_connection_errors=retry_connection_errors,
                observability_query_timeout_sec=observability_query_timeout_sec,
                idle_transaction_timeout_sec=idle_transaction_timeout_sec,
            )

    def __init__(
        self,
        *,
        system_database_url: str,
        engine_kwargs: Dict[str, Any],
        engine: Optional[sa.Engine],
        schema: Optional[str],
        serializer: Serializer,
        executor_id: Optional[str],
        use_listen_notify: bool = True,
        notification_listener_polling_interval_sec: float = 1.0,
        notification_coalesce_sec: float = DEFAULT_NOTIFICATION_COALESCE_SEC,
        polling_concurrency: Optional[int] = None,
        app_name: Optional[str] = None,
        retry_connection_errors: bool = True,
        observability_query_timeout_sec: Optional[float] = None,
        idle_transaction_timeout_sec: Optional[float] = None,
    ):
        import sqlalchemy.dialects.postgresql as pg
        import sqlalchemy.dialects.sqlite as sq

        # Log system database connection information
        if engine:
            printable_sys_db_url = engine.url.render_as_string(hide_password=True)
            dbos_logger.info(
                f"Initializing DBOS system database with custom engine: {printable_sys_db_url} (schema: {schema})"
            )
        else:
            printable_sys_db_url = sa.make_url(system_database_url).render_as_string(
                hide_password=True
            )
            dbos_logger.info(
                f"Initializing DBOS system database with URL: {printable_sys_db_url} (schema: {schema})"
            )
            if system_database_url.startswith("sqlite"):
                dbos_logger.info(
                    f"Using SQLite as a system database. The SQLite system database is for development and testing. PostgreSQL is recommended for production use."
                )
            else:
                dbos_logger.info(
                    f"DBOS system database engine parameters: {engine_kwargs}"
                )

        # Configure and initialize the system database
        self.dialect = sq if system_database_url.startswith("sqlite") else pg
        self.serializer = serializer
        self.use_listen_notify = use_listen_notify
        # Whether db_retry blocks on a lost connection until it recovers, or raises.
        self._retry_connection_errors = retry_connection_errors
        # db_retry trusts the text-based SQLite retriability heuristic only on SQLite.
        self._is_sqlite = system_database_url.startswith("sqlite")
        # Hot-path statements, compiled once; see _execute_prepared.
        self._prepared_statements: Dict[
            Tuple[str, Tuple[str, ...]],
            Tuple[
                str,
                Dict[str, Callable[[Any], Any]],
                Dict[str, Any],
                Optional[List[str]],
            ],
        ] = {}
        # Statement timeout for observability reads, in ms. Unset takes the default; non-positive disables the cap.
        _validate_observability_query_timeout_sec(observability_query_timeout_sec)
        timeout_sec = (
            observability_query_timeout_sec
            if observability_query_timeout_sec is not None
            else DEFAULT_OBSERVABILITY_QUERY_TIMEOUT_SEC
        )
        self._observability_query_timeout_ms: Optional[int] = (
            # Floor at 1ms: PostgreSQL reads 0 as "no timeout", so truncating a
            # sub-millisecond request to 0 would hand back the loosest cap, not the tightest.
            max(1, int(timeout_sec * 1000))
            if timeout_sec > 0
            else None
        )

        if system_database_url.startswith("sqlite"):
            self.schema = None
        else:
            self.schema = schema if schema else "dbos"

        # Set before _create_engine, which applies it to each new connection. None disables it.
        _validate_idle_transaction_timeout_sec(idle_transaction_timeout_sec)
        idle_sec = (
            idle_transaction_timeout_sec
            if idle_transaction_timeout_sec is not None
            else DEFAULT_IDLE_TRANSACTION_TIMEOUT_SEC
        )
        self._idle_transaction_timeout_ms: Optional[int] = (
            # Floor at 1ms: PostgreSQL reads 0 as "no timeout".
            max(1, int(idle_sec * 1000))
            if idle_sec > 0
            else None
        )

        self._destroyed = False
        if engine:
            base_engine = prepare_engine(engine)
            self.created_engine = False
        else:
            base_engine = self._create_engine(system_database_url, engine_kwargs)
            self.created_engine = True
            # dispose() closes only checked-in connections; close any a straggler checks in after destroy, or it lives until GC.
            # Pool listeners carry over to the pool dispose() swaps in, so this also covers checkouts made after destroy.
            sa.event.listen(base_engine, "checkin", self._close_after_destroy)
        # Translate the placeholder schema to this instance's schema per-engine (None for SQLite = unqualified).
        self.engine = base_engine.execution_options(
            schema_translate_map={SCHEMA_PLACEHOLDER: self.schema}
        )
        self._is_cockroach = system_database_url.startswith(
            "cockroachdb"
        ) or self.engine.url.drivername.startswith("cockroachdb")
        self._engine_kwargs = engine_kwargs

        # Cap concurrent polling reads (default half the pool, min 1; non-positive disables) so a storm can't starve the control plane. See PollingLimiter.
        effective_pool_size = self._get_effective_pool_size(base_engine, engine_kwargs)
        polling_limit = (
            polling_concurrency
            if polling_concurrency is not None
            else max(1, effective_pool_size // 2)
        )
        self.poll_limiter = PollingLimiter(polling_limit)
        # Async result waits on one event loop and interval share one status watcher.
        self._status_watchers: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, Dict[float, _StatusWatcher]
        ] = weakref.WeakKeyDictionary()
        self._status_watchers_lock = threading.Lock()

        self.notifications_map = ThreadSafeEventDict()
        self.workflow_events_map = ThreadSafeEventDict()
        self.streams_map = ThreadSafeEventDict()
        self.executor_id = executor_id
        # The application this handle acts for; None writes unclaimed rows.
        self.app_name = app_name
        self._notification_listener_polling_interval_sec = (
            notification_listener_polling_interval_sec
        )
        self._notification_coalesce_sec = notification_coalesce_sec

        # Coalesced NOTIFY payloads keyed by channel, flushed off the write path by run_notifier (Postgres + L/N only).
        self._pending_notifications: Dict[str, Set[str]] = {}
        self._notifier_lock = threading.Lock()
        self._notifier_condition = threading.Condition(self._notifier_lock)

        self._listener_thread_lock = threading.Lock()
        self._listener_running = False

        # Per-(queue, partition key) created_at cursors: keep per-key queue order monotonic across batches
        self._batch_created_at_lock = threading.Lock()
        self._batch_created_at_cursors: Dict[Tuple[Optional[str], str], int] = {}

        # Now we can run background processes
        self._run_background_processes = True

    @staticmethod
    def _get_effective_pool_size(
        engine: sa.Engine, engine_kwargs: Dict[str, Any]
    ) -> int:
        """Determine the system database pool's effective max size, used to
        default the polling concurrency to half the pool.

        Prefer the engine's actual configured pool size (so a custom engine is
        respected), then the configured ``pool_size`` kwarg, then a default. A
        NullPool reports no size; fall through to the default in that case."""
        pool_size = getattr(engine.pool, "size", None)
        if callable(pool_size):
            try:
                actual = pool_size()
                if actual and actual > 0:
                    return int(actual)
            except Exception:
                pass
        configured = engine_kwargs.get("pool_size")
        if configured and configured > 0:
            return int(configured)
        return DEFAULT_SYS_DB_POOL_SIZE

    @abstractmethod
    def _create_engine(
        self, system_database_url: str, engine_kwargs: Dict[str, Any]
    ) -> sa.Engine:
        """Create a database engine specific to the database type."""
        pass

    @abstractmethod
    def run_migrations(self, fail_on_lock_timeout: bool = False) -> None:
        """Run database migrations specific to the database type."""
        pass

    @abstractmethod
    def verify_migrations(self) -> None:
        """Check the system database is migrated to the version this build requires.

        Creates and changes nothing: for a process configured with run_migrations
        disabled, whose database role may not be allowed to run DDL at all. Raises
        if the database is missing or behind.
        """
        pass

    def _assert_migration_version(
        self, current_version: int, latest_version: int
    ) -> None:
        """Raise unless the recorded migration version satisfies this build's."""
        # A database ahead of this build belongs to a newer peer, which the migration runner also tolerates.
        if current_version < latest_version:
            printable_url = self.engine.url.render_as_string(hide_password=True)
            raise DBOSInitializationError(
                f"System database {printable_url} is at schema version {current_version}, but this "
                f"version of DBOS requires {latest_version}. This process is configured with "
                f"run_migrations disabled, so it will not migrate it: either migrate the system "
                f"database out of band (`dbos migrate`) or launch with run_migrations enabled."
            )
        dbos_logger.debug(
            f"System database schema version {current_version} satisfies the required version {latest_version}"
        )

    def stop_background_processes(self) -> None:
        """Tell background threads to exit, waking the notifier and closing the listener connection so neither waits out its timeout."""
        self._run_background_processes = False
        with self._notifier_condition:
            self._notifier_condition.notify_all()
        self._cleanup_connections()

    # Destroy the pool when finished
    def destroy(self) -> None:
        self.stop_background_processes()
        if self.created_engine:
            # Set before dispose, so a connection checked in during it is closed rather than left in the old pool.
            self._destroyed = True
            self.engine.dispose()

    def _close_after_destroy(
        self, dbapi_connection: Any, connection_record: Any
    ) -> None:
        if self._destroyed:
            connection_record.invalidate()

    @abstractmethod
    def _cleanup_connections(self) -> None:
        """Clean up database-specific connections."""
        pass

    def _archive_values(self) -> Dict[str, Any]:
        """Columns a statement setting completed_at also sets, to queue the row for its
        application's archiver. Unclaimed rows have none, so retention collects them unmarked.
        """
        if not self.archive_completions:
            return {}
        claimed = self.tables.workflow_status.c.application_name.isnot(None)
        return {"archive_pending": sa.case((claimed, sa.true()), else_=sa.null())}

    def _now_ms_sql(self) -> Any:
        # Cast to BIGINT: EXTRACT yields numeric, which casts any bigint column compared against it, costing that column its index.
        # SQLite's CURRENT_TIMESTAMP is second-precision; use unixepoch('subsec') for ms where SQLite has it.
        if self.engine.dialect.name == "sqlite":
            if sqlite_has_subsec():
                return sa.cast(sa.func.unixepoch("subsec") * 1000, sa.BigInteger)
            return sa.cast(sa.func.strftime("%s", "now") * 1000, sa.BigInteger)
        return sa.cast(sa.func.extract("epoch", sa.func.now()) * 1000, sa.BigInteger)

    def _statement_ms_sql(self) -> Any:
        # Statement time, as workflow_status.created_at defaults to: now() is the transaction's start.
        if self.engine.dialect.name == "sqlite":
            return self._now_ms_sql()
        return sa.cast(
            sa.func.extract("epoch", sa.func.clock_timestamp()) * 1000, sa.BigInteger
        )

    # Key helpers: every statement locates a workflow's rows through these, so a sharded
    # subclass can add the shard key without rewriting the statement.

    @staticmethod
    def _reject_shard_key(workflow_id: Any, shard_key: Optional[str]) -> None:
        if shard_key is not None or (
            isinstance(workflow_id, str) and bound_shard_key(workflow_id) is not None
        ):
            raise DBOSException(
                "A shard key was given, but this system database is not sharded"
            )

    def _wf(
        self,
        table: sa.FromClause,
        workflow_id: Any,
        column: str = "workflow_uuid",
        *,
        shard_key: Optional[str] = None,
    ) -> List[sa.ColumnElement[bool]]:
        """Predicates selecting one workflow's rows in table."""
        self._reject_shard_key(workflow_id, shard_key)
        return [table.c[column] == workflow_id]

    def _wf_in(
        self, table: sa.FromClause, workflow_ids: Any
    ) -> List[sa.ColumnElement[bool]]:
        """Predicates selecting several workflows' rows in table."""
        for workflow_id in workflow_ids:
            self._reject_shard_key(workflow_id, None)
        return [table.c.workflow_uuid.in_(workflow_ids)]

    def _wf_join(self, left: Any, right: Any) -> sa.ColumnElement[bool]:
        """Condition joining two tables' rows of the same workflow."""
        return cast(
            sa.ColumnElement[bool], left.c.workflow_uuid == right.c.workflow_uuid
        )

    def _wf_values(
        self, workflow_id: str, *, shard_key: Optional[str] = None
    ) -> Dict[str, Any]:
        """Extra column values for a new row of this workflow."""
        self._reject_shard_key(workflow_id, shard_key)
        return {}

    def _parent_values(self, parent_workflow_id: Optional[str]) -> Dict[str, Any]:
        """Extra column values storing the shard key of a new workflow's parent."""
        return {}

    def _child_values(self, child_workflow_id: Optional[str]) -> Dict[str, Any]:
        """Extra column values storing the shard key of the workflow a step refers to."""
        return {}

    def _wf_columns(self, workflow_id: str) -> List[Tuple[str, Any]]:
        """Extra (column, expression) pairs for an INSERT ... SELECT of this workflow's rows."""
        return []

    def _execute_prepared(
        self,
        conn: Union[sa.Connection, Session],
        name: str,
        values: Dict[str, Any],
        build: Callable[[], Any],
        *,
        insert_columns: bool = True,
    ) -> Any:
        """Execute build()'s statement with values, building and compiling it only once per
        set of columns. values are the INSERT's columns, or with insert_columns=False the
        statement's own named bind parameters. SQLAlchemy never caches a postgresql.insert, so building and
        compiling the hot path's inserts on every call was a large share of a workflow's
        client CPU. The SQL is the engine's own compilation and each value goes through
        its type's bind processor, so what reaches the driver is unchanged. SQLite has no
        schema to render ahead of time, so there the statement is built per call.
        """
        connection = conn.connection() if isinstance(conn, Session) else conn
        # A caller's connection may use another driver, so it compiles the statement itself.
        if self._is_sqlite or connection.dialect is not self.engine.dialect:
            return conn.execute(build(), values)
        key = (name, tuple(values))
        prepared = self._prepared_statements.get(key)
        if prepared is None:
            dialect = self.engine.dialect
            compiled = build().compile(
                dialect=dialect,
                column_keys=list(values) if insert_columns else None,
                schema_translate_map={SCHEMA_PLACEHOLDER: self.schema},
                render_schema_translate=True,
            )
            processors: Dict[str, Callable[[Any], Any]] = {}
            # The statement's own constants, such as a status it compares against, are
            # bind parameters too; their values are fixed, so they are kept with the SQL.
            constants: Dict[str, Any] = {}
            for bind_name, bind in compiled.binds.items():
                processor = bind.type.dialect_impl(dialect).bind_processor(dialect)
                if processor is not None:
                    processors[bind_name] = processor
                if bind_name not in values:
                    constants[bind_name] = bind.value
            # The parameters in order, for a driver that takes them by position.
            positions = compiled.positiontup
            prepared = (str(compiled), processors, constants, positions)
            self._prepared_statements[key] = prepared
        sql, processors, constants, positions = prepared
        params = {
            k: processors[k](v) if k in processors else v
            for k, v in {**constants, **values}.items()
        }
        if positions is not None:
            return connection.exec_driver_sql(sql, tuple(params[k] for k in positions))
        return connection.exec_driver_sql(sql, params)

    def _key_conflict(self, *columns: Any) -> List[Any]:
        """Conflict target for a unique key of a workflow table."""
        return list(columns)

    def _insert_rows(
        self,
        conn: Union[sa.Connection, Session],
        build: Callable[[List[Dict[str, Any]]], sa.Executable],
        rows: List[Dict[str, Any]],
        *,
        returning: bool = False,
    ) -> List[sa.Row[Any]]:
        """Insert rows, returning the RETURNING rows if asked. One statement here; a sharded
        subclass inserts row by row, since routers broadcast a multi-row VALUES."""
        result = conn.execute(build(rows))
        return list(result) if returning else []

    def _claim_gate(
        self, queue_name: str, partition_key: Optional[str]
    ) -> List[sa.ColumnElement[bool]]:
        """Predicates a queue claim must also meet, evaluated once before it scans; a
        sharded subclass caps the claimers per key at a time."""
        return []

    def _uses_claim_locks(self) -> bool:
        """Whether queue claims serialize on transaction-scoped advisory locks."""
        return False

    def _claim_lock(
        self, c: sa.Connection, queue_name: str, partition_key: Optional[str]
    ) -> Optional[bool]:
        """Whether a claim took its budget scope's transaction lock; None if there is nothing to claim."""
        raise NotImplementedError

    def _partition_locks(
        self, c: sa.Connection, queue_name: str, partition_keys: List[str]
    ) -> List[str]:
        """Which of partition_keys a sweep's transaction locked."""
        raise NotImplementedError

    def _scoped(self, table: Any) -> List[sa.ColumnElement[bool]]:
        """Predicates confining a statement that names no single workflow to the current shard."""
        return []

    def _scoped_columns(self) -> List[Tuple[str, Any]]:
        """Extra (column, expression) pairs for an INSERT ... SELECT confined to the current shard."""
        return []

    def _global(self, table: sa.FromClause) -> List[sa.ColumnElement[bool]]:
        """Predicates selecting a global table's rows (queues, schedules, versions)."""
        return []

    def _global_values(self) -> Dict[str, Any]:
        """Extra column values for a new row of a global table."""
        return {}

    def _key_in(
        self, table: sa.FromClause, shard_keys: List[str], column: str = "shard_key"
    ) -> List[sa.ColumnElement[bool]]:
        """Predicates selecting rows whose column holds one of these shard keys."""
        raise DBOSException("Filtering by shard key requires a sharded system database")

    def _key_column(
        self, table: sa.FromClause, column: str = "shard_key"
    ) -> Optional[sa.ColumnElement[Any]]:
        """A shard key column to read back with a row, if this handle has one."""
        return None

    def _schedule_values(self, schedule: "WorkflowSchedule") -> Dict[str, Any]:
        """Extra column values storing the shard key a schedule's workflows run under."""
        if schedule.get("shard_key") is not None:
            raise DBOSException(
                "Scheduling under a shard key requires a sharded system database"
            )
        return {}

    def _schedule_key_column(self) -> Optional[sa.ColumnElement[Any]]:
        """The column holding the shard key a schedule's workflows run under, if any."""
        return None

    def _key_hint(self, workflow_id: str) -> Optional[str]:
        """This workflow's shard key, resolved now for a statement or waiter that needs it later."""
        self._reject_shard_key(workflow_id, None)
        return None

    def _waiter(self, workflow_id: str, name: str) -> Tuple[str, WaiterComponents]:
        """The waiter-map key for a workflow's topic or key, and what the listener checks
        for it. Keyed waiters are told apart, as one ID can live under several keys."""
        key = self._key_hint(workflow_id)
        payload = f"{workflow_id}::{name}"
        return (payload if key is None else f"{len(key)}:{key}:{payload}"), (
            workflow_id,
            name,
            key,
        )

    @contextmanager
    def _own_key(
        self,
        workflow_id: str,
        ctx: Optional["DBOSContext"] = None,
        *,
        key: Optional[str] = None,
    ) -> Generator[None, None, None]:
        """Address a workflow's own rows by its own key: key when the caller knows it, else
        the running workflow's, even where a same-ID workflow is bound as a target."""
        if key is None:
            ctx = ctx if ctx is not None else get_local_dbos_context()
            if ctx is not None and ctx.workflow_id == workflow_id:
                key = ctx.shard_key
        with bind_shard_keys({workflow_id: key}):
            yield

    @staticmethod
    def _name_filter(
        col: sa.ColumnElement[Any], value: Optional[Union[str, List[str]]]
    ) -> sa.ColumnElement[bool]:
        """Rows owned by these applications plus unclaimed ones, which belong to
        every application. Unset, or empty, matches every application."""
        if not value:
            return sa.true()
        names = [value] if isinstance(value, str) else value
        return sa.or_(col.in_(names), col.is_(None))

    def _latest_application_version(
        self, c: sa.Connection, application_name: Optional[str]
    ) -> Optional[sa.Row[Any]]:
        """Newest version an application can see: its own plus unclaimed ones, or every
        application's when unnamed, as _name_filter scopes them."""
        av = self.tables.application_versions
        columns = [
            av.c.version_id,
            av.c.version_name,
            av.c.version_timestamp,
            av.c.created_at,
            av.c.application_name,
        ]
        query: Union[sa.Select[Any], sa.CompoundSelect[Any]]
        if not application_name:
            query = (
                sa.select(*columns)
                .where(*self._global(av))
                .order_by(av.c.version_timestamp.desc())
            )
        else:
            # Probe each eligible owner separately; an OR filter can scan an unbounded history of newer peer versions.
            # Keep the constant owner in the ordering so the IS NULL probe uses the composite index too.
            # Each probe is a derived table because SQLite rejects parenthesized compound members.
            probes = [
                sa.select(*columns)
                .where(*self._global(av))
                .where(owner)
                .order_by(av.c.application_name, av.c.version_timestamp.desc())
                .limit(1)
                .subquery()
                for owner in (
                    av.c.application_name == application_name,
                    av.c.application_name.is_(None),
                )
            ]
            query = sa.union_all(*(sa.select(*probe.c) for probe in probes)).order_by(
                sa.desc("version_timestamp")
            )
        return c.execute(query.limit(1)).fetchone()

    def _in_flight_status_prover(self) -> sa.ColumnElement[bool]:
        """SQLite only: a literal copy of the in-flight partial indexes' predicate for its
        prepare-time prover. Omitted on Postgres, whose planner would count it twice."""
        if self.engine.dialect.name != "sqlite":
            return sa.true()
        return self.tables.workflow_status.c.status.in_(
            [
                sa.literal_column(f"'{WorkflowStatusString.ENQUEUED.value}'"),
                sa.literal_column(f"'{WorkflowStatusString.PENDING.value}'"),
            ]
        )

    @contextmanager
    def _observability_query(
        self, *, capped: bool = True
    ) -> Generator[sa.Connection, None, None]:
        """A transaction for read-only introspection reads: workflow and step listings,
        aggregates, and metrics. Capped by a statement timeout, so one scanning a huge
        table cannot hold back xmin for minutes and stall autovacuum database-wide.
        capped=False for an identity read a primary key already bounds."""
        timeout_ms = self._observability_query_timeout_ms if capped else None
        with self.engine.begin() as c:
            if timeout_ms is not None:
                self._set_statement_timeout(c, timeout_ms)
            try:
                yield c
            except DBAPIError as e:
                if timeout_ms is not None and self._is_statement_timeout(e):
                    raise DBOSQueryTimeoutError(timeout_ms / 1000) from e
                raise

    def _set_statement_timeout(self, conn: sa.Connection, timeout_ms: int) -> None:
        """Cap how long each statement in this transaction may run. A database with no
        equivalent (SQLite) runs its observability queries uncapped."""

    def _is_statement_timeout(self, error: DBAPIError) -> bool:
        """Whether this error is the statement timeout firing rather than a real failure."""
        return False

    def _observability_filter(
        self, col: sa.ColumnElement[Any], value: Optional[Union[str, List[str]]]
    ) -> sa.ColumnElement[bool]:
        """_name_filter defaulted to this handle's own application: an unset filter
        scopes to what this application owns, not to every application's rows. A
        handle with no application of its own still matches every one."""
        return self._name_filter(col, value if value is not None else self.app_name)

    def _resolve_row_owner(
        self,
        conn: sa.Connection,
        table: sa.Table,
        name_col: sa.ColumnElement[Any],
        name: str,
        owner: Optional[str],
        kind: str,
    ) -> Optional[str]:
        """Owner to persist when writing a row that may already exist. A nameless writer
        leaves the owner intact; a named one collides only with a different name."""
        existing = conn.execute(
            sa.select(table.c.application_name).where(
                *self._global(table), name_col == name
            )
        ).fetchone()
        if existing is None or existing[0] is None:
            return owner
        current: Optional[str] = existing[0]
        if owner is None or current == owner:
            return current
        # A version name is computed or pinned, so "pick another" is config advice, not a rename.
        take_a_new_name = (
            f"set a distinct application_version for '{owner}'"
            if kind == "Application version"
            else f"give '{owner}' a different {kind.lower()} name"
        )
        raise DBOSException(
            f"{kind} '{name}' is already registered by application "
            f"'{current}' in this system database. {kind} names must be "
            "unique across applications sharing a system database. Either "
            f"{take_a_new_name}, or, if '{current}' was renamed to '{owner}', "
            "re-own its rows first with dbos rename-application"
        )

    def _insert_workflow_status(
        self,
        status: WorkflowStatusInternal,
        conn: Union[sa.Connection, Session],
        *,
        creator_xid: Optional[str],
        reuse_policy: Optional[WorkflowIDReusePolicy] = None,
    ) -> tuple[WorkflowStatuses, bool]:
        """Insert a workflow's status row, or return the existing row unchanged."""
        # Without a creator_xid the check below cannot tell a fresh insert from an existing row.
        assert (
            reuse_policy != "reject" or creator_xid is not None
        ), "workflow_id_reuse_policy 'reject' requires a creator_xid"
        wf_status: WorkflowStatuses = status["status"]
        should_execute = True
        _enqueued_statuses = [
            WorkflowStatusString.ENQUEUED.value,
            WorkflowStatusString.DELAYED.value,
        ]

        values = dict(
            **self._wf_values(status["workflow_uuid"], shard_key=status["shard_key"]),
            workflow_uuid=status["workflow_uuid"],
            status=status["status"],
            name=status["name"],
            class_name=status["class_name"],
            config_name=status["config_name"],
            executor_id=status["executor_id"],
            application_version=status["app_version"],
            application_id=status["app_id"],
            authenticated_user=status["authenticated_user"],
            authenticated_roles=status["authenticated_roles"],
            assumed_role=status["assumed_role"],
            queue_name=status["queue_name"],
            recovery_attempts=(1 if wf_status not in _enqueued_statuses else 0),
            workflow_timeout_ms=status["workflow_timeout_ms"],
            workflow_deadline_epoch_ms=status["workflow_deadline_epoch_ms"],
            deduplication_id=status["deduplication_id"],
            priority=status["priority"],
            serialization=status["serialization"],
            queue_partition_key=status["queue_partition_key"],
            parent_workflow_id=status["parent_workflow_id"],
            **self._parent_values(status["parent_workflow_id"]),
            creator_xid=creator_xid,
            # A direct start runs at once, so its creator token also owns the execution.
            owner_xid=(
                creator_xid if wf_status == WorkflowStatusString.PENDING.value else None
            ),
            delay_until_epoch_ms=status["delay_until_epoch_ms"],
            attributes=status["attributes"],
            schedule_name=status["schedule_name"],
            debounce_deadline_epoch_ms=status["debounce_deadline_epoch_ms"],
            is_debounced=status["is_debounced"],
            application_name=status["application_name"],
            object_name=status["object_name"],
            object_id=status["object_id"],
        )
        ws = self.tables.workflow_status
        build_status_insert = lambda: (
            self.dialect.insert(ws)
            # A no-op update, so an existing row comes back unchanged for the caller to inspect.
            .on_conflict_do_update(
                index_elements=self._key_conflict("workflow_uuid"),
                set_={"creator_xid": ws.c.creator_xid},
            ).returning(
                ws.c.status,
                ws.c.name,
                ws.c.class_name,
                ws.c.config_name,
                ws.c.queue_name,
                ws.c.creator_xid,
                ws.c.serialization,
                ws.c.object_name,
                ws.c.object_id,
            )
        )

        input_values = dict(
            **self._wf_values(status["workflow_uuid"], shard_key=status["shard_key"]),
            workflow_uuid=status["workflow_uuid"],
            inputs=status["inputs"],
        )
        build_inputs_insert = lambda: self.dialect.insert(
            self.tables.workflow_input
        ).on_conflict_do_nothing(index_elements=self._key_conflict("workflow_uuid"))
        try:
            results = self._execute_prepared(
                conn, "insert_workflow_status", values, build_status_insert
            )
        except DBAPIError as dbapi_error:
            # Unique constraint violation for the deduplication ID
            if self._is_unique_constraint_violation(dbapi_error):
                assert status["deduplication_id"] is not None
                assert status["queue_name"] is not None
                raise DBOSQueueDeduplicatedError(
                    status["workflow_uuid"],
                    status["queue_name"],
                    status["deduplication_id"],
                )
            else:
                raise

        row = results.fetchone()

        if row is not None:
            m = row._mapping
            # Check the started workflow matches the expected name, class_name, config_name, and queue_name
            # A mismatch indicates a workflow starting with the same UUID but different functions, which would throw an exception.
            wf_status = m["status"]
            # A row carrying another creator_xid was already there; a retried commit carries ours.
            if reuse_policy == "reject" and m["creator_xid"] != creator_xid:
                raise DBOSWorkflowIDInUseError(
                    status["workflow_uuid"], m["status"], m["name"]
                )
            err_msg: Optional[str] = None
            if m["name"] != status["name"]:
                err_msg = f"Workflow already exists with a different function name: {m['name']}, but the provided function name is: {status['name']}"
            elif m["class_name"] != status["class_name"]:
                err_msg = f"Workflow already exists with a different class name: {m['class_name']}, but the provided class name is: {status['class_name']}"
            elif m["config_name"] != status["config_name"]:
                err_msg = f"Workflow already exists with a different config name: {m['config_name']}, but the provided config name is: {status['config_name']}"
            elif (m["object_name"], m["object_id"]) != (
                status["object_name"],
                status["object_id"],
            ):
                err_msg = f"Workflow already exists on a different durable object: {m['object_name']}/{m['object_id']}, but the provided object is: {status['object_name']}/{status['object_id']}"
            elif m["queue_name"] != status["queue_name"]:
                # This is a warning because a different queue name is not necessarily an error.
                dbos_logger.warning(
                    f"Workflow already exists in queue: {m['queue_name']}, but the provided queue name is: {status['queue_name']}. The queue is not updated."
                )
            if err_msg is not None:
                raise DBOSConflictingWorkflowError(status["workflow_uuid"], err_msg)

            if creator_xid != m["creator_xid"]:
                should_execute = False

            status["serialization"] = m["serialization"]

        # After the checks above, so a rejected start writes no inputs.
        self._execute_prepared(
            conn, "insert_workflow_input", input_values, build_inputs_insert
        )
        return wf_status, should_execute

    @db_retry()
    def dead_letter_workflows(
        self, workflow_ids: List[str], *, min_recovery_attempts: int
    ) -> None:
        """Dead-letter claimed workflows that exhausted their attempts, keeping their queue.

        Guarded on PENDING like every other claim-owning write, and on the attempt
        count the decision was read from: a row someone else has already moved on,
        or given a fresh budget by resume, is left alone.
        """
        if not workflow_ids:
            return
        with self.engine.begin() as c:
            now_ms = self._now_ms_sql()
            update = (
                sa.update(self.tables.workflow_status)
                .where(*self._wf_in(self.tables.workflow_status, workflow_ids))
                .where(
                    self.tables.workflow_status.c.status
                    == WorkflowStatusString.PENDING.value
                )
                .where(
                    self.tables.workflow_status.c.recovery_attempts
                    >= min_recovery_attempts
                )
                .values(
                    status=WorkflowStatusString.MAX_RECOVERY_ATTEMPTS_EXCEEDED.value,
                    owner_xid=None,
                    deduplication_id=None,
                    started_at_epoch_ms=None,
                    updated_at=now_ms,
                    completed_at=now_ms,
                    **self._archive_values(),
                )
            )
            returning = self._waiter_returning()
            if not returning:
                c.execute(update)
                return
            rows = c.execute(update.returning(*returning)).fetchall()
            self._wake_result_waiters_txn(c, list(rows))

    @db_retry()
    def update_workflow_outcome(
        self,
        workflow_id: str,
        status: WorkflowStatuses,
        *,
        output: Optional[str] = None,
        error: Optional[str] = None,
        owner_xid: Optional[str] = None,
    ) -> bool:
        """Record a workflow's terminal outcome, reporting whether the write landed.

        The write applies only to a row still owned by owner_xid, which defaults to
        the calling execution's token; a caller outside the workflow's context must pass it.

        Returning False means the row was CANCELLED, dead-lettered, already
        terminal, handed to another execution (e.g. by a concurrent resume or
        recovery), or gone entirely.
        """
        if owner_xid is None:
            owner_xid = current_owner_xid(workflow_id)
        assert owner_xid is not None, f"No ownership token for workflow {workflow_id}"
        if not self._outcome_in_one_statement():
            return self._update_workflow_outcome_in_transaction(
                workflow_id, status, output=output, error=error, owner_xid=owner_xid
            )
        # One statement, run in autocommit: a single round trip, where a transaction of
        # the UPDATE and the output's upsert took four (BEGIN, two statements, COMMIT).
        # The upsert reads only the UPDATE's returned rows, so the output is written
        # exactly when the status write lands, as before; when it does not, no orphan
        # payload is left.
        keys = self._wf_values(workflow_id)
        values: Dict[str, Any] = {
            **{f"key_{column}": value for column, value in keys.items()},
            "wf_id": workflow_id,
            "new_status": status,
            "output": output,
            "error": error,
            "owner": owner_xid,
        }
        wakes = self._wakes_result_waiters()
        if wakes:
            values["wake_key"] = result_suspend_key(workflow_id)

        def build() -> Any:
            ws, wo = self.tables.workflow_status, self.tables.workflow_output
            # One object per name, so each parameter appears once in the statement's binds.
            param = {
                name: sa.bindparam(name, type_=wo.c[name[4:]].type)
                for name in values
                if name.startswith("key_")
            }
            param["wf_id"] = sa.bindparam("wf_id", type_=ws.c.workflow_uuid.type)
            now_ms = self._now_ms_sql()
            update = (
                sa.update(ws)
                .values(
                    status=sa.bindparam("new_status", type_=ws.c.status.type),
                    # As the workflow is complete, remove its deduplication ID
                    deduplication_id=None,
                    # A finished workflow has no owner.
                    owner_xid=None,
                    updated_at=now_ms,
                    completed_at=now_ms,
                    **self._archive_values(),
                )
                .where(
                    *[
                        ws.c[name[4:]] == p
                        for name, p in param.items()
                        if name != "wf_id"
                    ]
                )
                .where(ws.c.workflow_uuid == param["wf_id"])
                # A held token implies PENDING; a status predicate can lure the planner off the primary key.
                .where(
                    ws.c.owner_xid == sa.bindparam("owner", type_=ws.c.owner_xid.type)
                )
            )
            updated = (
                update.returning(ws.c.result_waiter_ids)
                if wakes
                else update.returning(sa.literal_column("1"))
            ).cte("updated")
            insert = self.dialect.insert(wo)
            stored = (
                insert.from_select(
                    [*keys, "workflow_uuid", "output", "error"],
                    sa.select(
                        *[param[f"key_{column}"] for column in keys],
                        param["wf_id"],
                        sa.bindparam("output", type_=wo.c.output.type),
                        sa.bindparam("error", type_=wo.c.error.type),
                    ).where(sa.exists(sa.select(1).select_from(updated))),
                )
                # excluded is the row this INSERT proposed, so these are the values above.
                .on_conflict_do_update(
                    index_elements=self._key_conflict("workflow_uuid"),
                    set_={
                        "output": insert.excluded.output,
                        "error": insert.excluded.error,
                    },
                )
                # CockroachDB refuses a data-modifying CTE without RETURNING.
                .returning(sa.literal_column("1")).cte("stored")
            )
            # Selecting from the CTEs rather than inserting at the top level lets a
            # router see the shard key: PgDog sends an INSERT ... SELECT to every shard.
            completed = sa.select(sa.func.count()).select_from(updated).add_cte(stored)
            if not wakes:
                return completed
            # The waiters come from RETURNING, which sees an append that committed while this waited on the row lock.
            woken = (
                sa.update(ws)
                .where(
                    ws.c.workflow_uuid.in_(
                        sa.select(sa.func.unnest(updated.c.result_waiter_ids))
                    )
                )
                .values(
                    **self._wake_values(
                        sa.bindparam("wake_key", type_=ws.c.suspend_key.type)
                    )
                )
                .returning(sa.literal_column("1"))
                .cte("woken")
            )
            return completed.add_cte(woken)

        with self.engine.connect() as c:
            c.execution_options(isolation_level="AUTOCOMMIT")
            result = self._execute_prepared(
                c,
                "update_workflow_outcome",
                values,
                build,
                insert_columns=False,
            )
            return bool(result.scalar())

    def _wakes_result_waiters(self) -> bool:
        """Whether completions wake result waiters: get_result(suspend=True) is refused when sharded or on CockroachDB."""
        return not self.sharded and not self._is_cockroach

    def _waiter_returning(self) -> List[Any]:
        """Columns a completing UPDATE returns for _wake_result_waiters_txn; none without waiters to wake."""
        ws = self.tables.workflow_status
        if not self._wakes_result_waiters():
            return []
        return [ws.c.workflow_uuid, ws.c.result_waiter_ids]

    def _wake_values(self, key: Any) -> Dict[str, Any]:
        """Values making a workflow SUSPENDED under key (a result_suspend_key) or in wait_first due for the background pass."""
        ws = self.tables.workflow_status
        # Tested in SET, not WHERE: a park committed after the snapshot is re-read only for rows WHERE matched, and the planner can't scan idx_workflow_status_suspended.
        return {
            "delay_until_epoch_ms": sa.case(
                (
                    (ws.c.status == WorkflowStatusString.SUSPENDED.value)
                    & (
                        (ws.c.suspend_key == key)
                        | (ws.c.suspend_key == WAIT_FIRST_SUSPEND_KEY)
                    ),
                    0,
                ),
                else_=ws.c.delay_until_epoch_ms,
            )
        }

    def _wake_result_waiters_txn(
        self, conn: Union[sa.Connection, Session], rows: List[Any]
    ) -> None:
        """Wake the waiters of the workflows a completing UPDATE returned (_waiter_returning);
        the caller's transaction still holds those rows' locks."""
        if not self._wakes_result_waiters():
            return
        ws = self.tables.workflow_status
        for workflow_id, waiters in rows:
            if waiters:
                conn.execute(
                    sa.update(ws)
                    .where(*self._wf_in(ws, list(waiters)))
                    .values(**self._wake_values(result_suspend_key(workflow_id)))
                )

    def _outcome_in_one_statement(self) -> bool:
        """Whether update_workflow_outcome writes in one statement; SQLite cannot put an
        UPDATE in a WITH clause."""
        return not self._is_sqlite

    def _update_workflow_outcome_in_transaction(
        self,
        workflow_id: str,
        status: WorkflowStatuses,
        *,
        output: Optional[str],
        error: Optional[str],
        owner_xid: str,
    ) -> bool:
        """update_workflow_outcome as a transaction of two statements, for a backend
        that cannot run it as one."""
        with self.engine.begin() as c:
            now_ms = self._now_ms_sql()
            update = (
                sa.update(self.tables.workflow_status)
                .values(
                    status=status,
                    # As the workflow is complete, remove its deduplication ID
                    deduplication_id=None,
                    # A finished workflow has no owner.
                    owner_xid=None,
                    updated_at=now_ms,
                    completed_at=now_ms,
                    **self._archive_values(),
                )
                .where(*self._wf(self.tables.workflow_status, workflow_id))
                # As in update_workflow_outcome: the owner check alone implies PENDING.
                .where(self.tables.workflow_status.c.owner_xid == owner_xid)
            )
            returning = self._waiter_returning()
            if returning:
                rows = c.execute(update.returning(*returning)).fetchall()
                written = len(rows)
            else:
                written = c.execute(update).rowcount
            if written == 0:
                # The outcome was not ours to write, so leave no orphan payload.
                return False
            if returning:
                self._wake_result_waiters_txn(c, list(rows))
            output_values = dict(
                **self._wf_values(workflow_id),
                workflow_uuid=workflow_id,
                output=output,
                error=error,
            )

            def build_output_upsert() -> Any:
                insert = self.dialect.insert(self.tables.workflow_output)
                # excluded is the row this INSERT proposed, so these are the values above.
                return insert.on_conflict_do_update(
                    index_elements=self._key_conflict("workflow_uuid"),
                    set_={
                        "output": insert.excluded.output,
                        "error": insert.excluded.error,
                    },
                )

            self._execute_prepared(
                c, "upsert_workflow_output", output_values, build_output_upsert
            )
            return True

    def cancel_workflows(
        self,
        workflow_ids: list[str],
        cancel_children: bool = False,
        *,
        caller_workflow_id: Optional[str] = None,
        conn: Optional[sa.Connection] = None,
    ) -> None:
        def _cancel_workflows(c: sa.Connection, ids: list[str]) -> None:
            now_ms = self._now_ms_sql()
            # Set the workflows' status to CANCELLED, keeping their queue for a later
            # resume, unless already complete or cancelled (a repeat restamps completion).
            update = (
                sa.update(self.tables.workflow_status)
                .where(*self._wf_in(self.tables.workflow_status, ids))
                .where(
                    self.tables.workflow_status.c.status.notin_(
                        [
                            WorkflowStatusString.SUCCESS.value,
                            WorkflowStatusString.ERROR.value,
                            WorkflowStatusString.CANCELLED.value,
                        ]
                    )
                )
                .values(
                    status=WorkflowStatusString.CANCELLED.value,
                    owner_xid=None,
                    deduplication_id=None,
                    suspend_key=None,
                    started_at_epoch_ms=None,
                    updated_at=now_ms,
                    completed_at=now_ms,
                    **self._archive_values(),
                )
            )
            returning = self._waiter_returning()
            if not returning:
                c.execute(update)
                return
            rows = c.execute(update.returning(*returning)).fetchall()
            self._wake_result_waiters_txn(c, list(rows))

        def _do(c: sa.Connection) -> None:
            # Cascade level by level in one transaction, cancelling each level before reading its children.
            visited: set[str] = set(workflow_ids)
            frontier: list[str] = list(workflow_ids)
            descendant = False
            while frontier:
                refuse_self_target(
                    caller_workflow_id, frontier, "cancel", descendant=descendant
                )
                _cancel_workflows(c, frontier)
                if not cancel_children:
                    return
                children = self._direct_children_txn(c, frontier)
                frontier = [child for child in children if child not in visited]
                visited.update(frontier)
                descendant = True

        if conn is not None:
            _do(conn)
            return

        @db_retry(sys_db=self)
        def _standalone() -> None:
            with self.engine.begin() as c:
                _do(c)

        _standalone()

    def resume_workflows(
        self,
        workflow_ids: list[str],
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        caller_workflow_id: Optional[str] = None,
        conn: Optional[sa.Connection] = None,
    ) -> None:
        refuse_self_target(caller_workflow_id, workflow_ids, "resume")

        def _do(c: sa.Connection) -> None:
            # Check existence separately: a zero-row update also means "already complete", a legal no-op.
            existing = set(
                c.execute(
                    sa.select(self.tables.workflow_status.c.workflow_uuid).where(
                        *self._wf_in(self.tables.workflow_status, workflow_ids)
                    )
                ).scalars()
            )
            missing = [wfid for wfid in workflow_ids if wfid not in existing]
            if missing:
                raise DBOSNonExistentWorkflowError("target", ", ".join(missing))
            # Set the workflows' status to ENQUEUED and clear recovery attempts and deadline,
            # but only if the workflow is not already complete.
            c.execute(
                sa.update(self.tables.workflow_status)
                .where(*self._wf_in(self.tables.workflow_status, workflow_ids))
                .where(
                    self.tables.workflow_status.c.status.notin_(
                        [
                            WorkflowStatusString.SUCCESS.value,
                            WorkflowStatusString.ERROR.value,
                        ]
                    )
                )
                .values(
                    status=WorkflowStatusString.ENQUEUED.value,
                    owner_xid=None,
                    **self._requeue_values(queue_name, queue_partition_key),
                    recovery_attempts=0,
                    workflow_deadline_epoch_ms=None,
                    deduplication_id=None,
                    suspend_key=None,
                    started_at_epoch_ms=None,
                    updated_at=self._now_ms_sql(),
                    completed_at=None,
                    archive_pending=None,
                )
            )

        if conn is not None:
            _do(conn)
            return

        @db_retry(sys_db=self)
        def _standalone() -> None:
            with self.engine.begin() as c:
                _do(c)

        _standalone()

    def _requeue_values(
        self, queue_name: Optional[str], queue_partition_key: Optional[str]
    ) -> Dict[str, Any]:
        """Queue columns for a re-enqueue: only what is passed changes; otherwise the row
        keeps its queue (the internal one if it has none), partition key, and priority.
        """
        ws = self.tables.workflow_status
        values: Dict[str, Any] = dict(
            queue_name=(
                queue_name
                if queue_name is not None
                else sa.func.coalesce(ws.c.queue_name, INTERNAL_QUEUE_NAME)
            )
        )
        if queue_partition_key is not None:
            values["queue_partition_key"] = queue_partition_key
        return values

    def set_workflow_delay(
        self,
        workflow_id: str,
        *,
        delay_seconds: Optional[float] = None,
        delay_until_epoch_ms: Optional[int] = None,
        conn: Optional[sa.Connection] = None,
    ) -> None:
        """Set or update the delay on a workflow. Only affects DELAYED workflows."""
        if delay_until_epoch_ms is not None and delay_seconds is not None:
            raise DBOSException(
                "Specify either delay_seconds or delay_until_epoch_ms, not both"
            )
        if delay_until_epoch_ms is not None:
            if delay_until_epoch_ms < 0:
                raise DBOSException("delay_until_epoch_ms must be >= 0")
            resolved = delay_until_epoch_ms
        elif delay_seconds is not None:
            if delay_seconds < 0:
                raise DBOSException("delay_seconds must be >= 0")
            resolved = int((time.time() + delay_seconds) * 1000)
        else:
            raise DBOSException(
                "Must specify either delay_seconds or delay_until_epoch_ms"
            )

        def _do(c: sa.Connection) -> None:
            c.execute(
                sa.update(self.tables.workflow_status)
                .where(*self._wf(self.tables.workflow_status, workflow_id))
                .where(
                    self.tables.workflow_status.c.status
                    == WorkflowStatusString.DELAYED.value
                )
                .values(
                    delay_until_epoch_ms=resolved,
                    updated_at=self._now_ms_sql(),
                )
            )

        if conn is not None:
            _do(conn)
            return

        @db_retry(sys_db=self)
        def _standalone() -> None:
            with self.engine.begin() as c:
                _do(c)

        _standalone()

    @db_retry()
    def get_deduplicated_workflow(
        self, queue_name: str, deduplication_id: str
    ) -> Optional[str]:
        """The workflow currently holding this deduplication ID, or None if it is unheld.

        A workflow releases its deduplication ID when it leaves the queue, so this
        returns only workflows still enqueued (or running, until they complete).
        """
        with self.engine.begin() as c:
            row = c.execute(
                sa.select(self.tables.workflow_status.c.workflow_uuid)
                .where(self.tables.workflow_status.c.queue_name == queue_name)
                .where(
                    self.tables.workflow_status.c.deduplication_id == deduplication_id
                )
            ).fetchone()
        return row[0] if row is not None else None

    def debounce_delayed_workflow(
        self,
        *,
        workflow_name: str,
        queue_name: str,
        deduplication_id: str,
        delay_until_epoch_ms: int,
        inputs: str,
        serialization: Optional[str],
        application_name: Optional[str],
        identity: DebounceIdentity,
        conn: Optional[sa.Connection] = None,
    ) -> DebounceResult:
        """Extend an existing debounced DELAYED workflow's delay and update its inputs.

        Performed as a single atomic transaction. The new delay is capped at the
        workflow's debounce_deadline_epoch_ms, if one is set. Matching on
        workflow_name ensures a debounce-key collision between different workflows
        (e.g. "a"+"b-c" vs "a-b"+"c") never overwrites another workflow's inputs;
        matching on ``identity`` likewise never moves one to another partition,
        instance or object. The bounce acts for ``application_name``: it extends
        only that application's holders plus unclaimed ones, claiming those for it.
        If nothing matched, returns the current holder (or that the key is unheld)
        so the caller can decide whether to start fresh or surface a conflict.

        Runs on ``conn`` if given, joining its transaction (e.g. a checkpointed
        step's via call_txn_as_step); otherwise in its own retried transaction.
        """

        def _do(c: sa.Connection) -> DebounceResult:
            wsc = self.tables.workflow_status.c
            identity_cols = [
                wsc.queue_partition_key,
                wsc.config_name,
                wsc.object_name,
                wsc.object_id,
            ]
            identity_values = [
                identity["queue_partition_key"],
                identity["config_name"],
                identity["object_name"],
                identity["object_id"],
            ]
            identity_match = [
                col.is_(None) if value is None else col == value
                for col, value in zip(identity_cols, identity_values)
            ]
            # Cap the new delay at the debounce deadline, if any (CASE not LEAST/min, for Postgres/SQLite portability).
            capped_delay = sa.case(
                (
                    sa.and_(
                        wsc.debounce_deadline_epoch_ms.isnot(None),
                        wsc.debounce_deadline_epoch_ms < delay_until_epoch_ms,
                    ),
                    wsc.debounce_deadline_epoch_ms,
                ),
                else_=delay_until_epoch_ms,
            )
            updated = c.execute(
                sa.update(self.tables.workflow_status)
                .where(wsc.name == workflow_name)
                .where(wsc.queue_name == queue_name)
                .where(wsc.deduplication_id == deduplication_id)
                .where(wsc.status == WorkflowStatusString.DELAYED.value)
                .where(wsc.is_debounced == True)
                .where(*identity_match)
                # Never extend a workflow the target application doesn't own; falls through to the holder below.
                .where(self._name_filter(wsc.application_name, application_name))
                .values(
                    delay_until_epoch_ms=capped_delay,
                    serialization=serialization,
                    updated_at=self._now_ms_sql(),
                    # Claim it for the target, as its dequeue would: left unclaimed, every peer coalesces onto the one workflow and the last inputs win.
                    application_name=sa.func.coalesce(
                        wsc.application_name, sa.literal(application_name)
                    ),
                )
                .returning(wsc.workflow_uuid)
            ).fetchone()
            if updated is not None:
                c.execute(
                    self.dialect.insert(self.tables.workflow_input)
                    .values(
                        workflow_uuid=updated[0],
                        inputs=inputs,
                        retention_timestamp=self._now_ms_sql(),
                    )
                    .on_conflict_do_update(
                        index_elements=self._key_conflict("workflow_uuid"),
                        set_={"inputs": inputs},
                    )
                )
                return {
                    "bounced_workflow_id": updated[0],
                    "holder_workflow_id": None,
                    "holder_is_debounced": False,
                    "holder_workflow_name": None,
                    "holder_application_name": None,
                    "holder_identity_matches": True,
                }
            # Unscoped, so a holder that blocked the update above is reportable.
            holder = c.execute(
                sa.select(
                    wsc.workflow_uuid,
                    wsc.is_debounced,
                    wsc.name,
                    wsc.application_name,
                    *identity_cols,
                )
                .where(*self._scoped(self.tables.workflow_status))
                .where(wsc.queue_name == queue_name)
                .where(wsc.deduplication_id == deduplication_id)
            ).fetchone()
            if holder is None:
                return {
                    "bounced_workflow_id": None,
                    "holder_workflow_id": None,
                    "holder_is_debounced": False,
                    "holder_workflow_name": None,
                    "holder_application_name": None,
                    "holder_identity_matches": True,
                }
            return {
                "bounced_workflow_id": None,
                "holder_workflow_id": holder[0],
                "holder_is_debounced": bool(holder[1]),
                "holder_workflow_name": holder[2],
                "holder_application_name": holder[3],
                "holder_identity_matches": list(holder[4:8]) == identity_values,
            }

        if conn is not None:
            return _do(conn)

        @db_retry(sys_db=self)
        def _standalone() -> DebounceResult:
            with self.engine.begin() as c:
                return _do(c)

        return _standalone()

    def update_workflow_attributes(
        self,
        workflow_ids: Union[str, Sequence[str]],
        attributes: Optional[Dict[str, Any]],
        *,
        merge: bool = False,
        remove: Sequence[str] = (),
        conn: Optional[sa.Connection] = None,
    ) -> None:
        """Replace the custom attributes of one or many workflows. Pass None to clear them.
        With merge=True, atomically write the given top-level keys and delete the remove
        keys instead, keeping every other key.
        All or nothing: if any workflow is missing, raise DBOSNonExistentWorkflowsError
        naming every missing ID and change nothing."""
        validate_workflow_attributes(attributes)
        if merge and attributes is None:
            raise DBOSException("Cannot merge None into workflow attributes")
        if remove and not merge:
            raise ValueError("Removing attribute keys requires merge=True")
        conflicting = [key for key in remove if key in (attributes or {})]
        if conflicting:
            raise ValueError(f"Attribute keys both set and removed: {conflicting}")

        ws = self.tables.workflow_status
        ids = list(
            dict.fromkeys(
                [workflow_ids] if isinstance(workflow_ids, str) else workflow_ids
            )
        )
        if not ids:
            return
        value: Any = attributes
        if merge:
            assert attributes is not None
            value = self._attribute_update_value(attributes, remove)

        def _do(c: sa.Connection) -> None:
            updated = set(
                c.execute(
                    sa.update(ws)
                    .where(*self._wf_in(ws, ids))
                    .values(attributes=value, updated_at=self._now_ms_sql())
                    .returning(ws.c.workflow_uuid)
                ).scalars()
            )
            missing = [workflow_id for workflow_id in ids if workflow_id not in updated]
            if missing:
                # Rolls back the update of the others.
                raise DBOSNonExistentWorkflowsError(missing)

        if conn is not None:
            _do(conn)
            return

        @db_retry(sys_db=self)
        def _standalone() -> None:
            with self.engine.begin() as c:
                _do(c)

        _standalone()

    def _attribute_update_value(
        self, set_attributes: Dict[str, Any], remove_keys: Sequence[str]
    ) -> Any:
        """A row's attributes with the set keys written and the remove keys deleted.
        Attributes that are NULL or not an object count as empty."""
        ws = self.tables.workflow_status
        if self._is_sqlite:
            # JSON paths can't name every key, and rebuilding with json_each alters integers
            # beyond 64 bits. So patch the named keys away and append the set ones as text.
            # Known limit: json_patch ends a key at NUL, so "a" also names "a\0b".
            return sa.text(
                """(
                SELECT CASE
                    WHEN :set_text = '{}' THEN kept
                    WHEN kept = '{}' THEN :set_text
                    ELSE substr(kept, 1, length(kept) - 1) || ',' || substr(:set_text, 2)
                END
                FROM (
                    SELECT json_patch(
                        CASE WHEN json_type(workflow_status.attributes) = 'object'
                        THEN workflow_status.attributes ELSE '{}' END,
                        :named_keys
                    ) AS kept
                )
            )"""
            ).bindparams(
                set_text=json.dumps(set_attributes, allow_nan=False),
                named_keys=json.dumps(dict.fromkeys([*set_attributes, *remove_keys])),
            )
        json_type = ws.c.attributes.type
        existing = sa.case(
            (sa.func.jsonb_typeof(ws.c.attributes) == "object", ws.c.attributes),
            else_=sa.literal({}, type_=json_type),
        )
        merged = existing.op("||")(sa.literal(set_attributes, type_=json_type))
        return merged.op("-")(sa.cast(list(remove_keys), sa.ARRAY(sa.Text)))

    def delete_workflows(
        self,
        workflow_ids: list[str],
        *,
        delete_children: bool = False,
        caller_workflow_id: Optional[str] = None,
        conn: Optional[sa.Connection] = None,
    ) -> None:
        """Delete workflows and all associated data from the system database,
        and with delete_children every workflow they started, recursively."""

        # Delete each level before reading its children, so a racing child start fails.
        def delete_trees(c: sa.Connection) -> None:
            visited: set[str] = set(workflow_ids)
            level: list[str] = list(workflow_ids)
            descendant = False
            while level:
                refuse_self_target(
                    caller_workflow_id, level, "delete", descendant=descendant
                )
                self._delete_workflow_rows(c, level)
                if not delete_children:
                    return
                level = [
                    child
                    for child in self._direct_children_txn(c, level)
                    if child not in visited
                ]
                visited.update(level)
                descendant = True

        if conn is not None:
            delete_trees(conn)
            return

        @db_retry(sys_db=self)
        def _standalone() -> None:
            with self.engine.begin() as c:
                delete_trees(c)

        _standalone()

    @db_retry()
    def _delete_workflows(self, workflow_ids: list[str]) -> None:
        with self.engine.begin() as c:
            self._delete_workflow_rows(c, workflow_ids)

    def _delete_workflow_rows(self, c: sa.Connection, workflow_ids: list[str]) -> None:
        # Status first: it waits out in-flight owned writes, so their payload goes too.
        c.execute(
            sa.delete(self.tables.workflow_status).where(
                *self._wf_in(self.tables.workflow_status, workflow_ids)
            )
        )
        # The payload tables carry no foreign key, so the status delete does
        # not cascade into them; without this they survive as orphans.
        for table in (
            self.tables.workflow_input,
            self.tables.workflow_output,
            self.tables.operation_outputs,
        ):
            c.execute(sa.delete(table).where(*self._wf_in(table, workflow_ids)))

    def rewind_workflow(
        self,
        workflow_id: str,
        start_step: int,
        *,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        conn: Optional[sa.Connection] = None,
    ) -> None:
        """Drop a workflow's history from start_step onwards and re-enqueue it under
        the same workflow ID, so a replay re-executes everything from that step.

        Unlike fork_workflow this writes no new workflow: peers keep addressing the same
        ID, and the workflow's mailbox, events, and streams are not copied anywhere.
        Unlike resume_workflows it applies only to workflows in a terminal state.

        When a workflow is rewound, all events and state from the specified start_step
        onwards are discarded, effectively rewinding the workflow to that point.

        Messages the discarded run consumed or received after the rewind point are
        deleted.

        Stream entries written by the discarded run remain in place,
        with the exception of the close sentinel that has to be removed
        so new entries can be appended.
        """
        if start_step < 1:
            raise ValueError(f"start_step must be >= 1, got {start_step}")

        def _do(c: sa.Connection) -> None:
            status = rewindable_status(
                workflow_id,
                c.execute(
                    sa.select(self.tables.workflow_status.c.status).where(
                        *self._wf(self.tables.workflow_status, workflow_id)
                    )
                ).scalar(),
            )
            self._rewind_workflow_txn(
                c,
                workflow_id,
                start_step,
                status,
                application_version=application_version,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
            )

        if conn is not None:
            _do(conn)
            return

        # Retries only transient errors: a refusal (missing, running, changed status) is the answer.
        @db_retry(sys_db=self)
        def _standalone() -> None:
            with self.engine.begin() as c:
                _do(c)

        _standalone()

    def rewind_workflows(
        self,
        workflow_ids: Sequence[str],
        start_steps: Sequence[int],
        *,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> None:
        """Rewind each workflow from its own start step, all or nothing in one
        transaction."""
        targets = rewind_targets(workflow_ids, start_steps)
        if not targets:
            return
        with self.engine.begin() as c:
            statuses = self._rewindable_statuses(c, list(targets))
            for workflow_id, start_step in targets.items():
                self._rewind_workflow_txn(
                    c,
                    workflow_id,
                    start_step,
                    statuses[workflow_id],
                    application_version=application_version,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                )

    def check_rewindable(self, workflow_ids: Sequence[str]) -> None:
        """Refuse, naming the workflow, if any of them is missing or still running."""
        with self.engine.begin() as c:
            self._rewindable_statuses(c, workflow_ids)

    def _rewindable_statuses(
        self, c: sa.Connection, workflow_ids: Sequence[str]
    ) -> Dict[str, str]:
        """Each workflow's status, refusing if any is missing or still running. Takes
        no locks: the guarded update in _rewind_workflow_txn catches a later change."""
        ws = self.tables.workflow_status
        rows = c.execute(
            sa.select(ws.c.workflow_uuid, ws.c.status).where(
                *self._wf_in(ws, workflow_ids)
            )
        ).fetchall()
        found: Dict[str, str] = {row[0]: row[1] for row in rows}
        return {
            workflow_id: rewindable_status(workflow_id, found.get(workflow_id))
            for workflow_id in workflow_ids
        }

    def _rewind_workflow_txn(
        self,
        c: sa.Connection,
        workflow_id: str,
        start_step: int,
        status: str,
        *,
        application_version: Optional[str],
        queue_name: Optional[str],
        queue_partition_key: Optional[str],
    ) -> None:
        """A rewind's statements, for a workflow already checked to be in status."""
        weh = self.tables.workflow_events_history
        events = self.tables.workflow_events

        # Rollback workflows events to the latest published value
        # before the rewind, using the workflow_events_history as an undo log.
        # Then rewind the workflow events history as well.
        discarded = weh.alias("discarded")

        def published_past_cut(key: Any) -> Any:
            """Whether this key was published at or past the cut."""
            return (
                sa.select(sa.literal(1))
                .where(
                    *self._wf(discarded, workflow_id),
                    discarded.c.key == key,
                    discarded.c.function_id >= start_step,
                )
                .exists()
            )

        # First delete all events published after the rewind point.
        c.execute(
            sa.delete(events).where(
                *self._wf(events, workflow_id), published_past_cut(events.c.key)
            )
        )

        # Then restore events, if any, as published before the rewind point.
        surviving = (
            sa.select(
                weh.c.workflow_uuid,
                weh.c.key,
                weh.c.value,
                weh.c.serialization,
                sa.func.row_number()
                .over(
                    partition_by=weh.c.key,
                    order_by=weh.c.function_id.desc(),
                )
                .label("rn"),
            )
            .where(
                *self._wf(weh, workflow_id),
                weh.c.function_id < start_step,
                published_past_cut(weh.c.key),
            )
            .subquery("surviving")
        )
        key_columns = self._wf_columns(workflow_id)
        c.execute(
            sa.insert(events).from_select(
                [
                    *[name for name, _ in key_columns],
                    "workflow_uuid",
                    "key",
                    "value",
                    "serialization",
                ],
                sa.select(
                    *[expr for _, expr in key_columns],
                    surviving.c.workflow_uuid,
                    surviving.c.key,
                    surviving.c.value,
                    surviving.c.serialization,
                ).where(surviving.c.rn == 1),
            )
        )

        # Clear streams' close sentinels: the rows a reader never reads ahead.
        c.execute(
            sa.delete(self.tables.streams).where(
                *self._wf(self.tables.streams, workflow_id),
                self.tables.streams.c.function_id >= start_step,
                self.tables.streams.c.value == _serialized_stream_closed_sentinel,
                self.tables.streams.c.serialization == DBOSPortableJSON.name(),
            )
        )

        # Discard steps and workflow events history
        for table in (self.tables.operation_outputs, weh):
            c.execute(
                sa.delete(table).where(
                    *self._wf(table, workflow_id), table.c.function_id >= start_step
                )
            )

        # Delete messages consumed or received after the rewind point
        c.execute(
            sa.delete(self.tables.notifications).where(
                *self._wf(self.tables.notifications, workflow_id, "destination_uuid"),
                (self.tables.notifications.c.consumed_by_function_id >= start_step)
                | (self.tables.notifications.c.consumed == False),
            )
        )

        c.execute(
            sa.delete(self.tables.workflow_output).where(
                *self._wf(self.tables.workflow_output, workflow_id)
            )
        )

        # Re-enqueue the workflow
        version_update = (
            {"application_version": application_version}
            if application_version is not None
            else {}
        )
        result = c.execute(
            sa.update(self.tables.workflow_status)
            .where(*self._wf(self.tables.workflow_status, workflow_id))
            .where(self.tables.workflow_status.c.status == status)
            .values(
                status=WorkflowStatusString.ENQUEUED.value,
                owner_xid=None,
                **version_update,
                **self._requeue_values(queue_name, queue_partition_key),
                recovery_attempts=0,
                workflow_deadline_epoch_ms=None,
                deduplication_id=None,
                suspend_key=None,
                started_at_epoch_ms=None,
                updated_at=self._now_ms_sql(),
                completed_at=None,
                archive_pending=None,
                output=None,
                error=None,
            )
        )
        if result.rowcount != 1:
            raise DBOSException(
                f"Workflow {workflow_id} changed status while being rewound; "
                "retry the rewind"
            )

    @staticmethod
    def _fork_queue_values(
        status: Any, queue_name: Optional[str], queue_partition_key: Optional[str]
    ) -> Dict[str, Any]:
        """A fork's queue columns: inherited from its original, except what is passed."""
        if queue_name is None:
            queue_name = status[12] if status[12] is not None else INTERNAL_QUEUE_NAME
        return dict(
            queue_name=queue_name,
            queue_partition_key=(
                queue_partition_key if queue_partition_key is not None else status[13]
            ),
            priority=status[14],
        )

    def _remap_wait_first_results(
        self, c: sa.Connection, mapping: sa.Subquery, replacements: dict[str, str]
    ) -> None:
        # wait_first checkpoints the winning ID as its output, not as child_workflow_id.
        # Replaying the wait must select the same child even if its handle changed.
        oo = self.tables.operation_outputs
        checkpoints = c.execute(
            sa.select(
                mapping.c.fork_id,
                oo.c.function_id,
                oo.c.child_workflow_id,
                oo.c.output,
                oo.c.serialization,
            )
            .where(
                *self._scoped(oo),
                oo.c.workflow_uuid == mapping.c.orig_id,
                oo.c.function_id < mapping.c.start_step,
                sa.or_(
                    oo.c.child_workflow_id.in_(list(replacements)),
                    oo.c.function_name.in_(["DBOS.waitFirst", "DBOSClient.waitFirst"]),
                ),
            )
            .order_by(oo.c.function_id)
        )
        started: set[tuple[str, str]] = set()
        updates = []
        for fork_id, step, child, output, serialization in checkpoints:
            if child is not None:
                started.add((fork_id, child))
                continue
            winner = deserialize_value(output, serialization, self.serializer)
            if isinstance(winner, str) and (fork_id, winner) in started:
                new_output, _ = serialize_value_as(
                    replacements[winner], serialization, self.serializer
                )
                updates.append(dict(fork_id=fork_id, step=step, winner=new_output))
        if updates:
            c.execute(
                sa.update(oo)
                .where(
                    *self._scoped(oo),
                    oo.c.workflow_uuid == sa.bindparam("fork_id"),
                    oo.c.function_id == sa.bindparam("step"),
                )
                .values(output=sa.bindparam("winner")),
                updates,
            )

    def fork_workflow(
        self,
        original_workflow_ids: list[str],
        forked_workflow_ids: list[str],
        start_steps: list[int],
        *,
        application_version: Optional[str],
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        replacement_children: Optional[dict[str, str]] = None,
        workflow_timeout_ms: Optional[int] = None,
        conn: Optional[sa.Connection] = None,
    ) -> list[str]:
        if not original_workflow_ids:
            return []
        if len(original_workflow_ids) != len(forked_workflow_ids) or len(
            original_workflow_ids
        ) != len(start_steps):
            raise ValueError(
                "original_workflow_ids, forked_workflow_ids, and start_steps "
                "must have the same length"
            )

        def _do(c: sa.Connection) -> None:
            rows = c.execute(
                sa.select(
                    self.tables.workflow_status.c.workflow_uuid,
                    self.tables.workflow_status.c.name,
                    self.tables.workflow_status.c.class_name,
                    self.tables.workflow_status.c.config_name,
                    self.tables.workflow_status.c.application_id,
                    self.tables.workflow_status.c.authenticated_user,
                    self.tables.workflow_status.c.authenticated_roles,
                    self.tables.workflow_status.c.assumed_role,
                    sa.func.coalesce(
                        self.tables.workflow_input.c.inputs,
                        self.tables.workflow_status.c.inputs,
                    ).label("inputs"),
                    self.tables.workflow_status.c.serialization,
                    self.tables.workflow_status.c.attributes,
                    self.tables.workflow_status.c.application_name,
                    self.tables.workflow_status.c.queue_name,
                    self.tables.workflow_status.c.queue_partition_key,
                    self.tables.workflow_status.c.priority,
                    # Read by position: new columns go last.
                    self.tables.workflow_status.c.object_name,
                    self.tables.workflow_status.c.object_id,
                )
                .select_from(
                    self.tables.workflow_status.outerjoin(
                        self.tables.workflow_input,
                        self._wf_join(
                            self.tables.workflow_status, self.tables.workflow_input
                        ),
                    )
                )
                .where(*self._wf_in(self.tables.workflow_status, original_workflow_ids))
            ).fetchall()

            status_by_id = {row[0]: row for row in rows}
            for original_workflow_id in original_workflow_ids:
                if original_workflow_id not in status_by_id:
                    raise DBOSNonExistentWorkflowError("target", original_workflow_id)
            statuses = [status_by_id[wid] for wid in original_workflow_ids]
            # One owner per fork, shared by its status row and its copied steps.
            fork_owners = {
                fork_id: (status[11] if status[11] is not None else self.app_name)
                for fork_id, status in zip(forked_workflow_ids, statuses)
            }
            # Bulk insert all forked workflow status rows in one statement.
            self._insert_rows(
                c,
                lambda batch: sa.insert(self.tables.workflow_status).values(batch),
                [
                    dict(
                        **self._wf_values(forked_workflow_id),
                        workflow_uuid=forked_workflow_id,
                        status=WorkflowStatusString.ENQUEUED.value,
                        name=status[1],
                        class_name=status[2],
                        config_name=status[3],
                        object_name=status[15],
                        object_id=status[16],
                        application_version=application_version,
                        application_id=status[4],
                        authenticated_user=status[5],
                        authenticated_roles=status[6],
                        serialization=status[9],
                        **self._fork_queue_values(
                            status, queue_name, queue_partition_key
                        ),
                        assumed_role=status[7],
                        forked_from=original_workflow_id,
                        attributes=status[10],
                        # Inherit the source's owner so the fork runs on the same application; claim an unclaimed one, as dequeue does.
                        application_name=fork_owners[forked_workflow_id],
                        workflow_timeout_ms=workflow_timeout_ms,
                    )
                    for original_workflow_id, forked_workflow_id, status in zip(
                        original_workflow_ids, forked_workflow_ids, statuses
                    )
                ],
            )

            self._insert_rows(
                c,
                lambda batch: sa.insert(self.tables.workflow_input).values(batch),
                [
                    dict(
                        **self._wf_values(forked_workflow_id),
                        workflow_uuid=forked_workflow_id,
                        inputs=status[8],
                    )
                    for forked_workflow_id, status in zip(forked_workflow_ids, statuses)
                ],
            )

            # Mark the original workflows as having been forked from.
            c.execute(
                sa.update(self.tables.workflow_status)
                .where(*self._wf_in(self.tables.workflow_status, original_workflow_ids))
                .values(was_forked_from=True)
            )

            # For workflows with start_step > 1, copy checkpoints/events/streams.
            # Build a mapping subquery of (orig_id, fork_id, start_step) so that
            # each table copy is a single SQL statement regardless of batch size.
            fork_mappings = [
                (orig, fork, step)
                for orig, fork, step in zip(
                    original_workflow_ids, forked_workflow_ids, start_steps
                )
                if step > 1
            ]

            if fork_mappings:
                mapping_subquery = sa.union_all(
                    *[
                        sa.select(
                            sa.literal(orig_id).label("orig_id"),
                            sa.literal(fork_id).label("fork_id"),
                            sa.literal(step, sa.BigInteger).label("start_step"),
                            # Cast, since an unclaimed fork makes this a bare NULL the union cannot type.
                            sa.cast(sa.literal(fork_owners[fork_id]), sa.Text).label(
                                "owner"
                            ),
                        )
                        for orig_id, fork_id, step in fork_mappings
                    ]
                ).subquery("mapping")

                oo = self.tables.operation_outputs
                # The forks live under their originals' shard key.
                key_columns = self._scoped_columns()
                key_names = [name for name, _ in key_columns]
                key_exprs = [expr for _, expr in key_columns]
                # A replacement child is a fork, so it shares the replaced child's key.
                child_key = self._key_column(oo, "child_shard_key")
                child_key_columns = [] if child_key is None else [child_key]

                child_wf_expr: sa.ColumnElement[Any] = oo.c.child_workflow_id
                if replacement_children and child_key is not None:
                    # A replacement names a child by ID, which can't pick one of several keys.
                    ambiguous = (
                        c.execute(
                            sa.select(oo.c.child_workflow_id)
                            .select_from(
                                mapping_subquery.join(
                                    oo,
                                    sa.and_(
                                        *self._scoped(oo),
                                        oo.c.workflow_uuid
                                        == mapping_subquery.c.orig_id,
                                        oo.c.function_id
                                        < mapping_subquery.c.start_step,
                                    ),
                                )
                            )
                            .where(
                                oo.c.child_workflow_id.in_(list(replacement_children))
                            )
                            .group_by(oo.c.child_workflow_id)
                            .having(sa.func.count(sa.distinct(child_key)) > 1)
                        )
                        .scalars()
                        .first()
                    )
                    if ambiguous is not None:
                        raise DBOSException(
                            f"Can't replace child workflow {ambiguous}: the forked steps "
                            "refer to children with that ID under more than one shard key"
                        )
                if replacement_children:
                    child_wf_expr = sa.case(
                        *[
                            (
                                oo.c.child_workflow_id == old_id,
                                sa.literal(new_id),
                            )
                            for old_id, new_id in replacement_children.items()
                        ],
                        else_=oo.c.child_workflow_id,
                    )

                # Copy step checkpoints for all applicable workflows.
                c.execute(
                    sa.insert(oo).from_select(
                        [
                            *key_names,
                            "workflow_uuid",
                            "function_id",
                            "output",
                            "error",
                            "serialization",
                            "function_name",
                            "child_workflow_id",
                            "started_at_epoch_ms",
                            "completed_at_epoch_ms",
                            "application_name",
                            "retention_timestamp",
                            *[col.name for col in child_key_columns],
                        ],
                        sa.select(
                            *key_exprs,
                            mapping_subquery.c.fork_id.label("workflow_uuid"),
                            oo.c.function_id,
                            oo.c.output,
                            oo.c.error,
                            oo.c.serialization,
                            oo.c.function_name,
                            child_wf_expr,
                            oo.c.started_at_epoch_ms,
                            oo.c.completed_at_epoch_ms,
                            mapping_subquery.c.owner,
                            # Never before the fork's created_at, which retention's payload sweep relies on.
                            self._statement_ms_sql(),
                            *child_key_columns,
                        ).select_from(
                            mapping_subquery.join(
                                oo,
                                sa.and_(
                                    *self._scoped(oo),
                                    oo.c.workflow_uuid == mapping_subquery.c.orig_id,
                                    oo.c.function_id < mapping_subquery.c.start_step,
                                ),
                            )
                        ),
                    )
                )

                if replacement_children:
                    self._remap_wait_first_results(
                        c, mapping_subquery, replacement_children
                    )

                weh = self.tables.workflow_events_history

                # Copy the workflow events history for all applicable workflows.
                c.execute(
                    sa.insert(weh).from_select(
                        [
                            *key_names,
                            "workflow_uuid",
                            "function_id",
                            "key",
                            "value",
                            "serialization",
                        ],
                        sa.select(
                            *key_exprs,
                            mapping_subquery.c.fork_id.label("workflow_uuid"),
                            weh.c.function_id,
                            weh.c.key,
                            weh.c.value,
                            weh.c.serialization,
                        ).select_from(
                            mapping_subquery.join(
                                weh,
                                sa.and_(
                                    *self._scoped(weh),
                                    weh.c.workflow_uuid == mapping_subquery.c.orig_id,
                                    weh.c.function_id < mapping_subquery.c.start_step,
                                ),
                            )
                        ),
                    )
                )

                # Copy only the latest version of each workflow event using a window
                # function instead of a per-workflow correlated subquery.
                ranked = (
                    sa.select(
                        mapping_subquery.c.fork_id.label("workflow_uuid"),
                        weh.c.key,
                        weh.c.value,
                        weh.c.serialization,
                        sa.func.row_number()
                        .over(
                            partition_by=[mapping_subquery.c.fork_id, weh.c.key],
                            order_by=weh.c.function_id.desc(),
                        )
                        .label("rn"),
                    ).select_from(
                        mapping_subquery.join(
                            weh,
                            sa.and_(
                                *self._scoped(weh),
                                weh.c.workflow_uuid == mapping_subquery.c.orig_id,
                                weh.c.function_id < mapping_subquery.c.start_step,
                            ),
                        )
                    )
                ).subquery("ranked")

                c.execute(
                    sa.insert(self.tables.workflow_events).from_select(
                        [
                            *key_names,
                            "workflow_uuid",
                            "key",
                            "value",
                            "serialization",
                        ],
                        sa.select(
                            *key_exprs,
                            ranked.c.workflow_uuid,
                            ranked.c.key,
                            ranked.c.value,
                            ranked.c.serialization,
                        ).where(ranked.c.rn == 1),
                    )
                )

                streams = self.tables.streams

                # Copy streams for all applicable workflows.
                c.execute(
                    sa.insert(streams).from_select(
                        [
                            *key_names,
                            "workflow_uuid",
                            "function_id",
                            "key",
                            "value",
                            "serialization",
                            "offset",
                        ],
                        sa.select(
                            *key_exprs,
                            mapping_subquery.c.fork_id.label("workflow_uuid"),
                            streams.c.function_id,
                            streams.c.key,
                            streams.c.value,
                            streams.c.serialization,
                            streams.c.offset,
                        ).select_from(
                            mapping_subquery.join(
                                streams,
                                sa.and_(
                                    *self._scoped(streams),
                                    streams.c.workflow_uuid
                                    == mapping_subquery.c.orig_id,
                                    streams.c.function_id
                                    < mapping_subquery.c.start_step,
                                ),
                            )
                        ),
                    )
                )

        if conn is not None:
            _do(conn)
            return forked_workflow_ids

        # Retries only transient errors: a refusal, such as a missing original, is the answer.
        @db_retry(sys_db=self)
        def _standalone() -> None:
            with self.engine.begin() as c:
                _do(c)

        _standalone()
        return forked_workflow_ids

    def get_workflow_status(
        self, workflow_uuid: str
    ) -> Optional[WorkflowStatusInternal]:
        statuses = self.get_workflow_statuses([workflow_uuid])
        return statuses[0] if statuses else None

    def get_cancelled_workflow_ids(self, workflow_ids: List[str]) -> Set[str]:
        """Which of these workflows are CANCELLED, for the preemptible-step poller."""
        ws = self.tables.workflow_status

        # Decorated per chunk so a reconnect retries one chunk; the permit frees across backoff.
        @db_retry(sys_db=self)
        def fetch_chunk(chunk: List[str]) -> List[str]:
            with self.poll_limiter, self.engine.begin() as c:
                return [
                    row[0]
                    for row in c.execute(
                        sa.select(ws.c.workflow_uuid).where(
                            *self._wf_in(ws, chunk),
                            ws.c.status == WorkflowStatusString.CANCELLED.value,
                        )
                    ).fetchall()
                ]

        cancelled: Set[str] = set()
        # Chunk the IN list to stay under bind-parameter limits, like get_workflow_statuses.
        chunk_size = 4096
        for start in range(0, len(workflow_ids), chunk_size):
            cancelled.update(fetch_chunk(workflow_ids[start : start + chunk_size]))
        return cancelled

    def get_workflow_statuses(
        self, workflow_ids: List[str]
    ) -> List[WorkflowStatusInternal]:
        """Fetch many statuses in one round trip per chunk, in the order requested.

        IDs with no row are omitted, so the result may be shorter than the input.
        """
        ws = self.tables.workflow_status
        key_column = self._key_column(ws)

        # Decorated per chunk so a reconnect retries one chunk, not the whole loop.
        @db_retry(sys_db=self)
        def fetch_chunk(chunk: List[str]) -> List[WorkflowStatusInternal]:
            with self.engine.begin() as c:
                rows = c.execute(
                    sa.select(
                        *(
                            [key_column.label("shard_key")]
                            if key_column is not None
                            else []
                        ),
                        ws.c.workflow_uuid,
                        ws.c.status,
                        ws.c.name,
                        ws.c.recovery_attempts,
                        ws.c.config_name,
                        ws.c.class_name,
                        ws.c.authenticated_user,
                        ws.c.authenticated_roles,
                        ws.c.assumed_role,
                        ws.c.queue_name,
                        ws.c.executor_id,
                        ws.c.created_at,
                        ws.c.updated_at,
                        ws.c.application_version,
                        ws.c.application_id,
                        ws.c.workflow_deadline_epoch_ms,
                        ws.c.workflow_timeout_ms,
                        ws.c.deduplication_id,
                        ws.c.priority,
                        sa.func.coalesce(
                            self.tables.workflow_input.c.inputs, ws.c.inputs
                        ).label("inputs"),
                        ws.c.queue_partition_key,
                        ws.c.forked_from,
                        ws.c.parent_workflow_id,
                        ws.c.started_at_epoch_ms,
                        ws.c.serialization,
                        ws.c.delay_until_epoch_ms,
                        ws.c.attributes,
                        ws.c.schedule_name,
                        ws.c.debounce_deadline_epoch_ms,
                        ws.c.is_debounced,
                        ws.c.application_name,
                        ws.c.object_name,
                        ws.c.object_id,
                    )
                    .select_from(
                        ws.outerjoin(
                            self.tables.workflow_input,
                            self._wf_join(ws, self.tables.workflow_input),
                        )
                    )
                    .where(*self._wf_in(ws, chunk))
                ).fetchall()
            # Keyed by column name, not position, so adding a column above cannot
            # silently shift every field.
            return [
                {
                    "workflow_uuid": m["workflow_uuid"],
                    "status": m["status"],
                    "name": m["name"],
                    "recovery_attempts": m["recovery_attempts"],
                    "config_name": m["config_name"],
                    "class_name": m["class_name"],
                    "authenticated_user": m["authenticated_user"],
                    "authenticated_roles": m["authenticated_roles"],
                    "assumed_role": m["assumed_role"],
                    "queue_name": m["queue_name"],
                    "executor_id": m["executor_id"],
                    "created_at": m["created_at"],
                    "updated_at": m["updated_at"],
                    "app_version": m["application_version"],
                    "app_id": m["application_id"],
                    "workflow_deadline_epoch_ms": m["workflow_deadline_epoch_ms"],
                    "workflow_timeout_ms": m["workflow_timeout_ms"],
                    "deduplication_id": m["deduplication_id"],
                    "priority": m["priority"],
                    "inputs": m["inputs"],
                    "queue_partition_key": m["queue_partition_key"],
                    "forked_from": m["forked_from"],
                    "parent_workflow_id": m["parent_workflow_id"],
                    "started_at_epoch_ms": m["started_at_epoch_ms"],
                    "serialization": m["serialization"],
                    "delay_until_epoch_ms": m["delay_until_epoch_ms"],
                    "attributes": m["attributes"],
                    "schedule_name": m["schedule_name"],
                    "debounce_deadline_epoch_ms": m["debounce_deadline_epoch_ms"],
                    "is_debounced": bool(m["is_debounced"]),
                    "application_name": m["application_name"],
                    "shard_key": m["shard_key"] if key_column is not None else None,
                    "object_name": m["object_name"],
                    "object_id": m["object_id"],
                }
                for m in (row._mapping for row in rows)
            ]

        found: Dict[str, WorkflowStatusInternal] = {}
        # Chunk the IN list to stay under bind-parameter limits (SQLite caps at 32766, libpq at 65535).
        chunk_size = 4096
        for start in range(0, len(workflow_ids), chunk_size):
            for status in fetch_chunk(workflow_ids[start : start + chunk_size]):
                found[status["workflow_uuid"]] = status
        return [found[id] for id in workflow_ids if id in found]

    def get_workflow_status_values(self, workflow_ids: List[str]) -> Dict[str, str]:
        """The status of each of these workflows that has a row, for the status watcher."""
        ws = self.tables.workflow_status

        # Not retried: a failed read wakes its waiters, whose own checks retry, so a
        # shard key that keeps failing can't hold up the reads for the other keys.
        def fetch_chunk(chunk: List[str]) -> List[Tuple[str, str]]:
            with self.poll_limiter, self.engine.begin() as c:
                return [
                    (row[0], row[1])
                    for row in c.execute(
                        sa.select(ws.c.workflow_uuid, ws.c.status).where(
                            *self._wf_in(ws, chunk)
                        )
                    ).fetchall()
                ]

        statuses: Dict[str, str] = {}
        # Chunk the IN list to stay under bind-parameter limits, like get_workflow_statuses.
        chunk_size = 4096
        for start in range(0, len(workflow_ids), chunk_size):
            statuses.update(fetch_chunk(workflow_ids[start : start + chunk_size]))
        return statuses

    async def _await_status(
        self, workflows: Tuple[_WatchedWorkflow, ...], polling_interval: float
    ) -> None:
        """Wait until a batched status read wakes this waiter (or the watcher gives up on it)."""
        loop = asyncio.get_running_loop()
        # Watchers are reached from several loops' threads; create them under a lock.
        with self._status_watchers_lock:
            per_loop = self._status_watchers.get(loop)
            if per_loop is None:
                per_loop = {}
                self._status_watchers[loop] = per_loop
            watcher = per_loop.get(polling_interval)
            if watcher is None:
                watcher = _StatusWatcher(self, loop, polling_interval)
                per_loop[polling_interval] = watcher
        waiter = watcher.register(workflows)
        try:
            await waiter.future
        finally:
            watcher.unregister(waiter)

    def _drop_status_watcher(
        self,
        loop_ref: "weakref.ref[asyncio.AbstractEventLoop]",
        interval: float,
        watcher: _StatusWatcher,
    ) -> None:
        # By the watcher's own loop: this can run in a finally with no loop running.
        loop = loop_ref()
        if loop is None:
            return
        with self._status_watchers_lock:
            per_loop = self._status_watchers.get(loop)
            if per_loop is not None and per_loop.get(interval) is watcher:
                del per_loop[interval]
                if not per_loop:
                    del self._status_watchers[loop]

    def _watched(self, workflow_ids: List[str]) -> Tuple[_WatchedWorkflow, ...]:
        # Resolved now: the watcher reads from its own context, outside the caller's bindings.
        return tuple((wfid, self._key_hint(wfid)) for wfid in workflow_ids)

    @db_retry()
    def _read_workflow_result_row(self, workflow_id: str) -> Optional[Any]:
        # Polling read under the limiter; acquired inside the db_retry body so the permit frees across backoff (like check_first_workflow_id).
        with self.poll_limiter, self.engine.begin() as c:
            return c.execute(
                sa.select(
                    self.tables.workflow_status.c.status,
                    sa.func.coalesce(
                        self.tables.workflow_output.c.output,
                        self.tables.workflow_status.c.output,
                    ),
                    sa.func.coalesce(
                        self.tables.workflow_output.c.error,
                        self.tables.workflow_status.c.error,
                    ),
                    self.tables.workflow_status.c.serialization,
                )
                .select_from(
                    self.tables.workflow_status.outerjoin(
                        self.tables.workflow_output,
                        self._wf_join(
                            self.tables.workflow_status, self.tables.workflow_output
                        ),
                    )
                )
                .where(*self._wf(self.tables.workflow_status, workflow_id))
            ).fetchone()

    def check_workflow_result(
        self, workflow_id: str, *, fail_if_missing: bool = False
    ) -> Union[NoResult, Any]:
        """Check if a workflow has completed and return its result.

        Returns NoResult() if the workflow is still pending/enqueued/delayed/not found.
        Returns the deserialized output on success.
        Raises on error, cancellation, or max recovery attempts exceeded.

        A missing row normally means the workflow has not been inserted yet, so
        it reports NoResult() and the poll keeps waiting for the row to appear.
        Callers that know the row must already exist (e.g. a run parking on an
        outcome it just failed to write) pass fail_if_missing to get a
        DBOSNonExistentWorkflowError instead of polling forever.
        """
        row = self._read_workflow_result_row(workflow_id)
        if row is None and fail_if_missing:
            raise DBOSNonExistentWorkflowError("target", workflow_id)
        if row is not None:
            status = row[0]
            if status == WorkflowStatusString.SUCCESS.value:
                output = row[1]
                return deserialize_value(output, row[3], self.serializer)
            elif status == WorkflowStatusString.ERROR.value:
                error = row[2]
                e: Exception = deserialize_exception(error, row[3], self.serializer)
                raise e
            elif status == WorkflowStatusString.CANCELLED.value:
                # Raise AwaitedWorkflowCancelledError here, not the cancellation exception
                # because the awaiting workflow is not being cancelled.
                raise DBOSAwaitedWorkflowCancelledError(workflow_id)
            elif status == WorkflowStatusString.MAX_RECOVERY_ATTEMPTS_EXCEEDED.value:
                raise DBOSAwaitedWorkflowMaxRecoveryAttemptsExceeded(workflow_id)
        return NoResult()

    def await_workflow_result(
        self,
        workflow_id: str,
        polling_interval: float,
        *,
        fail_if_missing: bool = False,
    ) -> Any:
        while True:
            result = self.check_workflow_result(
                workflow_id, fail_if_missing=fail_if_missing
            )
            if not isinstance(result, NoResult):
                return result
            time.sleep(polling_interval)

    async def await_workflow_result_async(
        self,
        workflow_id: str,
        polling_interval: float,
        *,
        fail_if_missing: bool = False,
    ) -> Any:
        watched: Optional[Tuple[_WatchedWorkflow, ...]] = None
        while True:
            result = await asyncio.to_thread(
                self.check_workflow_result, workflow_id, fail_if_missing=fail_if_missing
            )
            if not isinstance(result, NoResult):
                return result
            if watched is None:
                watched = await asyncio.to_thread(self._watched, [workflow_id])
            # One shared status read per interval wakes this wait, rather than a read of its own.
            await self._await_status(watched, polling_interval)

    @db_retry()
    def check_first_workflow_id(self, workflow_ids: List[str]) -> Union[NoResult, str]:
        """Check if at least one of the given workflows has completed.

        A workflow is considered complete when its status is not PENDING,
        ENQUEUED, DELAYED, or SUSPENDED.  Returns the workflow_uuid of the first
        completed workflow found, or NoResult() if none have completed.
        """
        if not workflow_ids:
            raise ValueError("workflow_ids must not be empty")
        # This is a polling read (wait_first): run it under the polling limiter.
        with self.poll_limiter, self.engine.begin() as c:
            row = c.execute(
                sa.select(
                    self.tables.workflow_status.c.workflow_uuid,
                )
                .where(
                    *self._wf_in(self.tables.workflow_status, workflow_ids),
                    ~self.tables.workflow_status.c.status.in_(
                        sorted(_NOT_COMPLETE_STATUSES)
                    ),
                )
                .limit(1)
            ).fetchone()
            if row is not None:
                result: str = row[0]
                return result
        return NoResult()

    def await_first_workflow_id(
        self, workflow_ids: List[str], polling_interval: float
    ) -> str:
        while True:
            result = self.check_first_workflow_id(workflow_ids)
            if not isinstance(result, NoResult):
                return result
            time.sleep(polling_interval)

    async def await_first_workflow_id_async(
        self, workflow_ids: List[str], polling_interval: float
    ) -> str:
        watched: Optional[Tuple[_WatchedWorkflow, ...]] = None
        while True:
            result = await asyncio.to_thread(self.check_first_workflow_id, workflow_ids)
            if not isinstance(result, NoResult):
                return result
            if watched is None:
                watched = await asyncio.to_thread(self._watched, workflow_ids)
            # One shared status read per interval wakes this wait, rather than a read of its own.
            await self._await_status(watched, polling_interval)

    @db_retry()
    def list_workflows(
        self,
        *,
        workflow_ids: Optional[List[str]] = None,
        status: Optional[str | list[str]] = None,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        completed_after: Optional[str] = None,
        completed_before: Optional[str] = None,
        dequeued_after: Optional[str] = None,
        dequeued_before: Optional[str] = None,
        name: Optional[str | list[str]] = None,
        app_version: Optional[str | list[str]] = None,
        forked_from: Optional[str | list[str]] = None,
        parent_workflow_id: Optional[str | list[str]] = None,
        user: Optional[str | list[str]] = None,
        queue_name: Optional[str | list[str]] = None,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        sort_desc: bool = False,
        workflow_id_prefix: Optional[str | list[str]] = None,
        load_input: bool = True,
        load_output: bool = True,
        executor_id: Optional[str | list[str]] = None,
        queues_only: bool = False,
        was_forked_from: Optional[bool] = None,
        is_fork: Optional[bool] = None,
        has_parent: Optional[bool] = None,
        attributes: Optional[Dict[str, Any]] = None,
        schedule_name: Optional[str | list[str]] = None,
        application_name: Optional[str | list[str]] = None,
        shard_key: Optional[str | list[str]] = None,
        parent_shard_key: Optional[str | list[str]] = None,
        skip_serialization: bool = False,
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        """
        Retrieve a list of workflows based on the search criteria.
        Returns a list of WorkflowStatus objects.

        With skip_serialization, input, output and error are left as stored, and each workflow
        carries their format in serialization, for a caller that passes them on.
        """

        # Normalize string-or-list parameters to lists
        def _to_list(val: Optional[str | list[str]]) -> Optional[list[str]]:
            if val is None:
                return None
            return val if isinstance(val, list) else [val]

        status_list = _to_list(status)
        name_list = _to_list(name)
        app_version_list = _to_list(app_version)
        forked_from_list = _to_list(forked_from)
        parent_workflow_id_list = _to_list(parent_workflow_id)
        user_list = _to_list(user)
        queue_name_list = _to_list(queue_name)
        executor_id_list = _to_list(executor_id)
        prefix_list = _to_list(workflow_id_prefix)
        schedule_name_list = _to_list(schedule_name)
        shard_key_list = _to_list(shard_key)
        parent_shard_key_list = _to_list(parent_shard_key)
        object_name_list = _to_list(object_name)
        object_id_list = _to_list(object_id)

        load_columns: List[Any] = [
            self.tables.workflow_status.c.workflow_uuid,
            self.tables.workflow_status.c.status,
            self.tables.workflow_status.c.name,
            self.tables.workflow_status.c.recovery_attempts,
            self.tables.workflow_status.c.config_name,
            self.tables.workflow_status.c.class_name,
            self.tables.workflow_status.c.authenticated_user,
            self.tables.workflow_status.c.authenticated_roles,
            self.tables.workflow_status.c.assumed_role,
            self.tables.workflow_status.c.queue_name,
            self.tables.workflow_status.c.executor_id,
            self.tables.workflow_status.c.created_at,
            self.tables.workflow_status.c.updated_at,
            self.tables.workflow_status.c.application_version,
            self.tables.workflow_status.c.application_id,
            self.tables.workflow_status.c.workflow_deadline_epoch_ms,
            self.tables.workflow_status.c.workflow_timeout_ms,
            self.tables.workflow_status.c.deduplication_id,
            self.tables.workflow_status.c.priority,
            self.tables.workflow_status.c.queue_partition_key,
            self.tables.workflow_status.c.forked_from,
            self.tables.workflow_status.c.parent_workflow_id,
            self.tables.workflow_status.c.started_at_epoch_ms,
            self.tables.workflow_status.c.delay_until_epoch_ms,
            self.tables.workflow_status.c.was_forked_from,
            self.tables.workflow_status.c.completed_at,
            self.tables.workflow_status.c.attributes,
            self.tables.workflow_status.c.schedule_name,
            self.tables.workflow_status.c.application_name,
            self.tables.workflow_status.c.object_name,
            self.tables.workflow_status.c.object_id,
        ]
        if load_input:
            load_columns.append(
                sa.func.coalesce(
                    self.tables.workflow_input.c.inputs,
                    self.tables.workflow_status.c.inputs,
                ).label("inputs")
            )
        if load_output:
            load_columns.append(
                sa.func.coalesce(
                    self.tables.workflow_output.c.output,
                    self.tables.workflow_status.c.output,
                ).label("output")
            )
            load_columns.append(
                sa.func.coalesce(
                    self.tables.workflow_output.c.error,
                    self.tables.workflow_status.c.error,
                ).label("error")
            )
        if load_input or load_output:
            load_columns.append(self.tables.workflow_status.c.serialization)
        key_column = self._key_column(self.tables.workflow_status)
        if key_column is not None:
            load_columns.append(key_column)
        parent_key_column = self._key_column(
            self.tables.workflow_status, "parent_shard_key"
        )
        if parent_key_column is not None:
            load_columns.append(parent_key_column)

        # Only join the payload tables the caller actually asked for.
        from_clause: Any = self.tables.workflow_status
        if load_input:
            from_clause = from_clause.outerjoin(
                self.tables.workflow_input,
                self._wf_join(self.tables.workflow_status, self.tables.workflow_input),
            )
        if load_output:
            from_clause = from_clause.outerjoin(
                self.tables.workflow_output,
                self._wf_join(self.tables.workflow_status, self.tables.workflow_output),
            )

        if queues_only:
            query = (
                sa.select(*load_columns)
                .select_from(from_clause)
                .where(
                    self.tables.workflow_status.c.queue_name.isnot(None),
                )
            )
            if not status_list:
                query = query.where(
                    self.tables.workflow_status.c.status.in_(
                        ["DELAYED", "ENQUEUED", "PENDING", "SUSPENDED"]
                    )
                )
        else:
            query = sa.select(*load_columns).select_from(from_clause)
        if sort_desc:
            query = query.order_by(self.tables.workflow_status.c.created_at.desc())
        else:
            query = query.order_by(self.tables.workflow_status.c.created_at.asc())
        if name_list:
            query = query.where(self.tables.workflow_status.c.name.in_(name_list))
        if schedule_name_list:
            query = query.where(
                self.tables.workflow_status.c.schedule_name.in_(schedule_name_list)
            )
        if object_name_list:
            query = query.where(
                self.tables.workflow_status.c.object_name.in_(object_name_list)
            )
        if object_id_list:
            query = query.where(
                self.tables.workflow_status.c.object_id.in_(object_id_list)
            )
        query = query.where(
            # A workflow ID is a global address, so an ID-keyed read is an identity
            # read: it takes an explicit filter but is never defaulted to this one.
            self._name_filter(
                self.tables.workflow_status.c.application_name, application_name
            )
            if workflow_ids
            else self._observability_filter(
                self.tables.workflow_status.c.application_name, application_name
            )
        )
        # An empty key list matches nothing, rather than every key.
        if shard_key_list is not None:
            query = query.where(
                *self._key_in(self.tables.workflow_status, shard_key_list)
            )
        if parent_shard_key_list is not None:
            query = query.where(
                *self._key_in(
                    self.tables.workflow_status,
                    parent_shard_key_list,
                    column="parent_shard_key",
                )
            )
        if user_list:
            query = query.where(
                self.tables.workflow_status.c.authenticated_user.in_(user_list)
            )
        if attributes:
            query = query.where(self._attributes_contains_clause(attributes))
        if start_time:
            query = query.where(
                self.tables.workflow_status.c.created_at
                >= int(datetime.datetime.fromisoformat(start_time).timestamp() * 1000)
            )
        if end_time:
            query = query.where(
                self.tables.workflow_status.c.created_at
                <= int(datetime.datetime.fromisoformat(end_time).timestamp() * 1000)
            )
        if completed_after:
            query = query.where(
                self.tables.workflow_status.c.completed_at
                >= int(
                    datetime.datetime.fromisoformat(completed_after).timestamp() * 1000
                )
            )
        if completed_before:
            query = query.where(
                self.tables.workflow_status.c.completed_at
                <= int(
                    datetime.datetime.fromisoformat(completed_before).timestamp() * 1000
                )
            )
        # dequeued_after/before filter on started_at_epoch_ms: that column is
        # populated on dequeue and surfaced as WorkflowStatus.dequeued_at.
        if dequeued_after:
            query = query.where(
                self.tables.workflow_status.c.started_at_epoch_ms
                >= int(
                    datetime.datetime.fromisoformat(dequeued_after).timestamp() * 1000
                )
            )
        if dequeued_before:
            query = query.where(
                self.tables.workflow_status.c.started_at_epoch_ms
                <= int(
                    datetime.datetime.fromisoformat(dequeued_before).timestamp() * 1000
                )
            )
        if status_list:
            query = query.where(self.tables.workflow_status.c.status.in_(status_list))
        if app_version_list:
            query = query.where(
                self.tables.workflow_status.c.application_version.in_(app_version_list)
            )
        if forked_from_list:
            query = query.where(
                self.tables.workflow_status.c.forked_from.in_(forked_from_list)
            )
        if parent_workflow_id_list:
            query = query.where(
                self.tables.workflow_status.c.parent_workflow_id.in_(
                    parent_workflow_id_list
                )
            )
        if workflow_ids:
            query = query.where(
                self.tables.workflow_status.c.workflow_uuid.in_(workflow_ids)
            )
        if prefix_list:
            query = query.where(
                sa.or_(
                    *[
                        self.tables.workflow_status.c.workflow_uuid.startswith(
                            p, autoescape=True
                        )
                        for p in prefix_list
                    ]
                )
            )
        if queue_name_list:
            query = query.where(
                self.tables.workflow_status.c.queue_name.in_(queue_name_list)
            )
        if executor_id_list:
            query = query.where(
                self.tables.workflow_status.c.executor_id.in_(executor_id_list)
            )
        if was_forked_from is not None:
            query = query.where(
                self.tables.workflow_status.c.was_forked_from == was_forked_from
            )
        # is_fork matches the forks themselves; was_forked_from matches the workflows they were forked from.
        if is_fork is not None:
            if is_fork:
                query = query.where(
                    self.tables.workflow_status.c.forked_from.isnot(None)
                )
            else:
                query = query.where(self.tables.workflow_status.c.forked_from.is_(None))
        if has_parent is not None:
            if has_parent:
                query = query.where(
                    self.tables.workflow_status.c.parent_workflow_id.isnot(None)
                )
            else:
                query = query.where(
                    self.tables.workflow_status.c.parent_workflow_id.is_(None)
                )
        if limit is not None:
            query = query.limit(limit)
        if offset:
            query = query.offset(offset)

        # An ID-keyed read is an identity read, as for application_name above:
        # workflow_uuid is the primary key, so the ID list already bounds it.
        with self._observability_query(capped=not workflow_ids) as c:
            rows = c.execute(query).fetchall()

        infos: List[WorkflowStatus] = []
        for row in rows:
            info = WorkflowStatus()
            info.workflow_id = row[0]
            info.status = row[1]
            info.name = row[2]
            info.recovery_attempts = row[3]
            info.config_name = row[4]
            info.class_name = row[5]
            info.authenticated_user = row[6]
            info.authenticated_roles = (
                json.loads(row[7]) if row[7] is not None else None
            )
            info.assumed_role = row[8]
            info.queue_name = row[9]
            info.executor_id = row[10]
            info.created_at = row[11]
            info.updated_at = row[12]
            info.app_version = row[13]
            info.app_id = row[14]
            info.workflow_deadline_epoch_ms = row[15]
            info.workflow_timeout_ms = row[16]
            info.deduplication_id = row[17]
            info.priority = row[18]
            info.queue_partition_key = row[19]
            info.forked_from = row[20]
            info.parent_workflow_id = row[21]
            info.dequeued_at = row[22]
            info.delay_until_epoch_ms = row[23]
            info.was_forked_from = row[24]
            info.completed_at = row[25]
            info.attributes = row[26]
            info.schedule_name = row[27]
            info.application_name = row[28]
            info.object_name = row[29]
            info.object_id = row[30]

            idx = 31
            raw_input = row[idx] if load_input else None
            if load_input:
                idx += 1
            raw_output = row[idx] if load_output else None
            raw_error = row[idx + 1] if load_output else None
            if load_output:
                idx += 2
            serialization = row[idx] if load_input or load_output else None
            if load_input or load_output:
                idx += 1
            info.shard_key = row[idx] if key_column is not None else None
            if key_column is not None:
                idx += 1
            info.parent_shard_key = row[idx] if parent_key_column is not None else None
            if skip_serialization:
                info.input = raw_input
                info.output = raw_output
                info.error = raw_error
                info.serialization = serialization
                infos.append(info)
                continue
            inputs, output, exception = safe_deserialize(
                self.serializer,
                serialization,
                info.workflow_id,
                serialized_input=raw_input,
                serialized_output=raw_output,
                serialized_exception=raw_error,
            )
            info.input = inputs
            info.output = output
            info.error = exception

            infos.append(info)
        return infos

    @db_retry()
    def get_pending_workflows(
        self, executor_id: str, app_version: Optional[str] = None
    ) -> list[GetPendingWorkflowsOutput]:
        key_column = self._key_column(self.tables.workflow_status)
        version_filter = (
            [self.tables.workflow_status.c.application_version == app_version]
            if app_version is not None
            else []
        )
        with self.engine.begin() as c:
            rows = c.execute(
                sa.select(
                    self.tables.workflow_status.c.workflow_uuid,
                    *(
                        [key_column.label("shard_key")]
                        if key_column is not None
                        else []
                    ),
                ).where(
                    self.tables.workflow_status.c.status
                    == WorkflowStatusString.PENDING.value,
                    self.tables.workflow_status.c.executor_id == executor_id,
                    *version_filter,
                    # executor_id defaults to "local", so it collides across applications.
                    self._name_filter(
                        self.tables.workflow_status.c.application_name, self.app_name
                    ),
                )
            ).fetchall()

            return [
                GetPendingWorkflowsOutput(
                    workflow_id=row.workflow_uuid,
                    shard_key=row.shard_key if key_column is not None else None,
                )
                for row in rows
            ]

    @db_retry()
    def list_workflow_steps(
        self,
        workflow_id: str,
        *,
        load_output: bool = True,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        skip_serialization: bool = False,
    ) -> List[StepInfo]:
        child_key = self._key_column(self.tables.operation_outputs, "child_shard_key")
        with self._observability_query() as c:
            query = (
                sa.select(
                    self.tables.operation_outputs.c.function_id,
                    self.tables.operation_outputs.c.function_name,
                    self.tables.operation_outputs.c.output,
                    self.tables.operation_outputs.c.error,
                    self.tables.operation_outputs.c.child_workflow_id,
                    self.tables.operation_outputs.c.started_at_epoch_ms,
                    self.tables.operation_outputs.c.completed_at_epoch_ms,
                    self.tables.operation_outputs.c.serialization,
                    *([] if child_key is None else [child_key]),
                )
                .where(*self._wf(self.tables.operation_outputs, workflow_id))
                .order_by(self.tables.operation_outputs.c.function_id)
            )
            if limit is not None:
                query = query.limit(limit)
            if offset is not None:
                query = query.offset(offset)
            rows = c.execute(query).fetchall()

        steps: List[StepInfo] = []
        for row in rows:
            if skip_serialization:
                steps.append(
                    SerializedStepInfo(
                        function_id=row[0],
                        function_name=row[1],
                        output=row[2] if load_output else None,
                        error=row[3] if load_output else None,
                        child_workflow_id=row[4],
                        child_shard_key=row[8] if child_key is not None else None,
                        started_at_epoch_ms=row[5],
                        completed_at_epoch_ms=row[6],
                        serialization=row[7],
                    )
                )
                continue
            if load_output:
                _, output, exception = safe_deserialize(
                    self.serializer,
                    row[7],
                    workflow_id,
                    serialized_input=None,
                    serialized_output=row[2],
                    serialized_exception=row[3],
                )
            else:
                output = None
                exception = None
            step = StepInfo(
                function_id=row[0],
                function_name=row[1],
                output=output,
                error=exception,
                child_workflow_id=row[4],
                child_shard_key=row[8] if child_key is not None else None,
                started_at_epoch_ms=row[5],
                completed_at_epoch_ms=row[6],
            )
            steps.append(step)
        return steps

    def _check_owner_txn(
        self, conn: Union[sa.Connection, Session], workflow_id: str, owner_xid: str
    ) -> None:
        """Raise DBOSWorkflowConflictIDError unless owner_xid still owns the workflow.

        The row stays locked until commit, so a hand-off (cancel, resume, recovery) cannot land between this check and the write.
        """
        ws = self.tables.workflow_status
        stmt: sa.Executable
        if self._is_sqlite:
            # A write, so pysqlite opens BEGIN IMMEDIATE here; a SELECT would run in autocommit.
            stmt = (
                sa.update(ws)
                .where(*self._wf(ws, workflow_id))
                .values(owner_xid=ws.c.owner_xid)
                .returning(ws.c.owner_xid)
            )
        else:
            # FOR NO KEY UPDATE
            stmt = (
                sa.select(ws.c.owner_xid)
                .where(*self._wf(ws, workflow_id))
                .with_for_update(key_share=True)
            )
        current = conn.execute(stmt).scalar()
        if current != owner_xid:
            raise DBOSWorkflowConflictIDError(workflow_id)

    def _record_operation_result_txn(
        self,
        result: OperationResultInternal,
        completed_at_epoch_ms: int,
        conn: Union[sa.Connection, Session],
        *,
        owner_xid: Optional[str] = None,
        child_values: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Insert the step row. owner_xid defaults to the calling execution's token; a caller
        writing on another workflow's behalf from inside a different context passes it.
        """
        error = result["error"]
        output = result["output"]
        assert error is None or output is None, "Only one of error or output can be set"

        if owner_xid is None:
            owner_xid = current_owner_xid(result["workflow_uuid"])
        assert (
            owner_xid is not None
        ), f"Workflow {result['workflow_uuid']} is writing a step outside its own execution"
        # SQLite has no row locks to take in a read, so it checks ownership with a separate write.
        fused = not self._is_sqlite
        if not fused:
            self._check_owner_txn(conn, result["workflow_uuid"], owner_xid)

        values: Dict[str, Any] = {
            **self._wf_values(result["workflow_uuid"]),
            "workflow_uuid": result["workflow_uuid"],
            "function_id": result["function_id"],
            "function_name": result["function_name"],
            "started_at_epoch_ms": result["started_at_epoch_ms"],
            "completed_at_epoch_ms": completed_at_epoch_ms,
            "output": output,
            "error": error,
            "child_workflow_id": result["child_workflow_id"],
            **(
                child_values
                if child_values is not None
                else self._child_values(result["child_workflow_id"])
            ),
            "serialization": result["serialization"],
            # Mirrors the parent: only the running application records its steps.
            "application_name": self.app_name,
        }

        def build() -> Any:
            oo = self.tables.operation_outputs
            return (
                self.dialect.insert(oo)
                # Explicit rather than the column default, so every engine
                # stamps a step the same way.
                .values(retention_timestamp=self._now_ms_sql())
                .on_conflict_do_update(
                    index_elements=self._key_conflict("workflow_uuid", "function_id"),
                    set_={"completed_at_epoch_ms": oo.c.completed_at_epoch_ms},
                )
                .returning(oo.c.completed_at_epoch_ms)
            )

        # Record the outcome. A row already there with another completion time is this
        # execution's own doing (a retry carries the same time), so it is nondeterminism, not a duplicate.
        try:
            if fused:
                columns = list(values)
                key_columns = list(self._wf_values(result["workflow_uuid"]))
                rows = self._execute_prepared(
                    conn,
                    "record_operation_result_fenced",
                    {**values, "owner": owner_xid},
                    lambda: self._fenced_step_insert(columns, key_columns),
                    insert_columns=False,
                ).fetchall()
                if len(rows) == 0:
                    raise DBOSWorkflowConflictIDError(result["workflow_uuid"])
            else:
                rows = self._execute_prepared(
                    conn, "record_operation_result", values, build
                ).fetchall()
            if len(rows) > 0:
                existing_completed_at = rows[0][0]
                if (
                    existing_completed_at is None
                    or int(existing_completed_at) != completed_at_epoch_ms
                ):
                    raise DBOSStepNondeterminismError(
                        result["workflow_uuid"], result["function_id"]
                    )

        except DBAPIError as dbapi_error:
            if self._is_unique_constraint_violation(dbapi_error):
                raise DBOSStepNondeterminismError(
                    result["workflow_uuid"], result["function_id"]
                )
            raise

    def _fenced_step_insert(
        self, columns: Sequence[str], key_columns: Sequence[str]
    ) -> Any:
        """An INSERT ... SELECT of a step row gated on a locking read of the owner, held until the write commits."""
        ws, oo = self.tables.workflow_status, self.tables.operation_outputs
        # One object per name, so each parameter appears once in the statement's binds.
        params = {c: sa.bindparam(c, type_=oo.c[c].type) for c in columns}
        # Key columns come from the locked row, so a sharded database runs the whole write on that row's shard.
        from_row = {*key_columns, "workflow_uuid"}
        source = (
            sa.select(
                *[ws.c[c] if c in from_row else params[c].label(c) for c in columns],
                self._now_ms_sql().label("retention_timestamp"),
            )
            .where(
                *[ws.c[c] == params[c] for c in key_columns],
                ws.c.workflow_uuid == params["workflow_uuid"],
                ws.c.owner_xid == sa.bindparam("owner", type_=ws.c.owner_xid.type),
            )
            .with_for_update(key_share=True)
        )
        return (
            self.dialect.insert(oo)
            .from_select([*columns, "retention_timestamp"], source)
            .on_conflict_do_update(
                index_elements=self._key_conflict("workflow_uuid", "function_id"),
                set_={"completed_at_epoch_ms": oo.c.completed_at_epoch_ms},
            )
            .returning(oo.c.completed_at_epoch_ms)
        )

    @db_retry()
    def get_workflow_owner(self, workflow_id: str) -> Optional[str]:
        """The workflow's current ownership token; None if unowned or missing."""
        with self.engine.begin() as c:
            return c.execute(
                sa.select(self.tables.workflow_status.c.owner_xid).where(
                    *self._wf(self.tables.workflow_status, workflow_id)
                )
            ).scalar()

    def record_operation_result(
        self,
        result: OperationResultInternal,
        *,
        completed_at_epoch_ms: Optional[int] = None,
        owner_xid: Optional[str] = None,
        owner_key: Optional[str] = None,
    ) -> None:
        # Outside the retry: the conflict check compares the stored completion to ours.
        completed_at = (
            completed_at_epoch_ms
            if completed_at_epoch_ms is not None
            else int(time.time() * 1000)
        )

        # Resolved before binding the caller's own key, which a same-ID child would share.
        child_values = self._child_values(result["child_workflow_id"])

        @db_retry(sys_db=self)
        def record_operation_result_retry() -> None:
            with (
                self._own_key(result["workflow_uuid"], key=owner_key),
                self._single_statement_connection() as c,
            ):
                self._record_operation_result_txn(
                    result,
                    completed_at,
                    c,
                    owner_xid=owner_xid,
                    child_values=child_values,
                )
            DebugTriggers.debug_trigger_point(DebugTriggers.DEBUG_TRIGGER_STEP_COMMIT)

        record_operation_result_retry()

    def record_step_retry(
        self,
        result: OperationResultInternal,
        sleep_function_id: int,
        seconds: float,
    ) -> float:
        """Checkpoint a failed step attempt and its backoff sleep in one transaction.
        The sleep row marks the attempt as retried; returns the sleep's end time."""
        now = time.time()
        completed_at = int(now * 1000)
        end_time = now + seconds
        sleep_result: OperationResultInternal = {
            "workflow_uuid": result["workflow_uuid"],
            "function_id": sleep_function_id,
            "function_name": "DBOS.sleep",
            "started_at_epoch_ms": completed_at,
            "output": DBOSPortableJSON.serialize(end_time),
            "error": None,
            "serialization": DBOSPortableJSON.name(),
            "child_workflow_id": None,
        }

        @db_retry(sys_db=self)
        def record_step_retry_retry() -> None:
            with self._own_key(result["workflow_uuid"]), self.engine.begin() as c:
                self._record_operation_result_txn(result, completed_at, c)
                self._record_operation_result_txn(sleep_result, int(end_time * 1000), c)
            DebugTriggers.debug_trigger_point(DebugTriggers.DEBUG_TRIGGER_STEP_COMMIT)

        record_step_retry_retry()
        return end_time

    def _record_operation_error(
        self,
        workflow_id: str,
        function_id: int,
        function_name: str,
        started_at_epoch_ms: int,
        error: Exception,
    ) -> None:
        """Checkpoint an internal operation's failure so a replay re-raises it instead of re-running."""
        try:
            serialized_e, serialization = serialize_exception(
                error, None, self.serializer
            )
            deserialize_exception(serialized_e, serialization, self.serializer)
        except Exception as ser_error:
            # A checkpoint replay could not load would wedge the workflow; leave it unrecorded so replay re-runs.
            dbos_logger.warning(
                f"Not checkpointing {function_name} failure in workflow {workflow_id}: its error cannot be serialized: {ser_error}"
            )
            return
        self.record_operation_result(
            {
                "workflow_uuid": workflow_id,
                "function_id": function_id,
                "function_name": function_name,
                "started_at_epoch_ms": started_at_epoch_ms,
                "output": None,
                "error": serialized_e,
                "serialization": serialization,
                "child_workflow_id": None,
            }
        )

    def _raise_recorded_error(self, recorded: RecordedResult) -> None:
        if recorded["error"] is not None:
            raise deserialize_exception(
                recorded["error"], recorded["serialization"], self.serializer
            )

    def _replay_recorded(self, recorded: RecordedResult, function_name: str) -> Any:
        """Return a recorded operation's output or re-raise its recorded error."""
        self._raise_recorded_error(recorded)
        if recorded["output"] is None:
            raise Exception(
                f"Recorded output and error are both None for {function_name}"
            )
        return deserialize_value(
            recorded["output"], recorded["serialization"], self.serializer
        )

    def record_get_result(
        self,
        result_workflow_id: str,
        output: Optional[str],
        error: Optional[str],
        serialization: Optional[str],
        ctx: Optional["DBOSContext"] = None,
        *,
        started_at_epoch_ms: int,
    ) -> None:
        if ctx is None:
            ctx = get_local_dbos_context()
            # Only record get_result called in workflow functions
            if ctx is None or not ctx.is_workflow():
                return
            ctx.function_id += 1  # Record the get_result as a step
        # Capture ids outside the retry: db_retry may re-run its body, but function_id must increment only once.
        workflow_id = ctx.workflow_id
        function_id = ctx.function_id
        owner_xid = current_owner_xid(workflow_id, ctx)
        # Resolved before binding the caller's own key, which a same-ID target would share.
        child_values = self._child_values(result_workflow_id)
        own_ctx = ctx

        @db_retry(sys_db=self)
        def record() -> None:
            with self._own_key(workflow_id, own_ctx):
                record_own()

        def record_own() -> None:
            # A duplicate row is a retry of this same record, so do nothing on conflict.
            # Lost ownership still raises DBOSWorkflowConflictIDError from the check below.
            sql = (
                self.dialect.insert(self.tables.operation_outputs)
                .values(
                    **self._wf_values(workflow_id),
                    workflow_uuid=workflow_id,
                    function_id=function_id,
                    function_name="DBOS.getResult",
                    output=output,
                    error=error,
                    child_workflow_id=result_workflow_id,
                    **child_values,
                    started_at_epoch_ms=started_at_epoch_ms,
                    completed_at_epoch_ms=int(time.time() * 1000),
                    retention_timestamp=self._now_ms_sql(),
                    serialization=serialization,
                    application_name=self.app_name,
                )
                .on_conflict_do_nothing()
            )
            with self.engine.begin() as c:
                if owner_xid is not None:
                    self._check_owner_txn(c, workflow_id, owner_xid)
                c.execute(sql)

        record()

    @abstractmethod
    def _is_unique_constraint_violation(self, dbapi_error: DBAPIError) -> bool:
        """Check if the error is a unique constraint violation."""
        pass

    @abstractmethod
    def _attributes_contains_clause(
        self, attributes: Dict[str, Any]
    ) -> sa.ColumnElement[bool]:
        """Build a clause matching workflows whose attributes contain all the given key-value pairs."""
        pass

    @abstractmethod
    def _is_foreign_key_violation(self, dbapi_error: DBAPIError) -> bool:
        """Check if the error is a foreign key violation."""
        pass

    def _check_operation_execution_txn(
        self,
        workflow_id: str,
        function_id: int,
        function_name: str,
        conn: Union[sa.Connection, Session],
    ) -> Optional[RecordedResult]:
        keys = self._wf_values(workflow_id)
        params: Dict[str, Any] = {
            **{f"key_{column}": value for column, value in keys.items()},
            "wf_id": workflow_id,
            "function_id": function_id,
        }
        child_key = self._key_column(self.tables.operation_outputs, "child_shard_key")

        def build() -> Any:
            ws, oo = self.tables.workflow_status, self.tables.operation_outputs
            # LEFT JOIN so the workflow's status comes back even when the step is not recorded.
            join = ws.outerjoin(
                oo,
                sa.and_(
                    self._wf_join(oo, ws),
                    oo.c.function_id
                    == sa.bindparam("function_id", type_=oo.c.function_id.type),
                ),
            )
            return (
                sa.select(
                    ws.c.status,
                    oo.c.output,
                    oo.c.error,
                    oo.c.function_name,
                    oo.c.child_workflow_id,
                    oo.c.serialization,
                    *([] if child_key is None else [child_key]),
                )
                .select_from(join)
                .where(
                    *[
                        ws.c[c] == sa.bindparam(f"key_{c}", type_=ws.c[c].type)
                        for c in keys
                    ],
                    ws.c.workflow_uuid
                    == sa.bindparam("wf_id", type_=ws.c.workflow_uuid.type),
                )
            )

        # The status and the recorded step in one statement, so they share a snapshot.
        row = self._execute_prepared(
            conn, "check_operation_execution", params, build, insert_columns=False
        ).first()

        # Check if the workflow exists
        assert row is not None, f"Error: Workflow {workflow_id} does not exist"

        # Get workflow status
        workflow_status = row[0]

        # If the workflow is cancelled, raise the exception
        if workflow_status == WorkflowStatusString.CANCELLED.value:
            raise DBOSWorkflowCancelledError(
                f"Workflow {workflow_id} is cancelled. Aborting function."
            )

        # function_name is non-nullable, so NULL means no step is recorded.
        if row[3] is None:
            return None

        # Extract operation output data
        output, error, recorded_function_name, child_workflow_id, serialization = (
            row[1],
            row[2],
            row[3],
            row[4],
            row[5],
        )

        # If the provided and recorded function name are different, throw an exception
        if function_name != recorded_function_name:
            raise DBOSUnexpectedStepError(
                workflow_id=workflow_id,
                step_id=function_id,
                expected_name=function_name,
                recorded_name=recorded_function_name,
            )

        result: RecordedResult = {
            "output": output,
            "error": error,
            "serialization": serialization,
            "child_workflow_id": child_workflow_id,
            "child_shard_key": row[6] if child_key is not None else None,
        }
        return result

    @db_retry()
    def check_operation_execution(
        self,
        workflow_id: str,
        function_id: int,
        function_name: str,
        *,
        owner_key: Optional[str] = None,
    ) -> Optional[RecordedResult]:
        with (
            self._own_key(workflow_id, key=owner_key),
            self._single_statement_connection() as c,
        ):
            return self._check_operation_execution_txn(
                workflow_id, function_id, function_name, c
            )

    def _find_fork_descendants_txn(
        self, workflow_ids: List[str], conn: Union[sa.Connection, Session]
    ) -> Dict[str, Set[str]]:
        """Return every workflow recursively forked from each of `workflow_ids`.

        Resolves all of the given roots together: one query per level of the fork
        forest covers every root at once, rather than a separate traversal per
        root. The `forked_from` edges discovered are accumulated into an adjacency
        map, then each root's descendant set (direct forks, forks of forks, ...,
        excluding the root itself) is computed in memory. Self-references and
        cycles (which should not occur) are ignored.
        """
        # Bulk breadth-first walk over the union of all roots, recording the
        # parent -> children edges of every reachable fork.
        children: Dict[str, List[str]] = {}
        seen: Set[str] = set(workflow_ids)
        frontier = list(dict.fromkeys(workflow_ids))
        while frontier:
            rows = conn.execute(
                sa.select(
                    self.tables.workflow_status.c.workflow_uuid,
                    self.tables.workflow_status.c.forked_from,
                ).where(
                    *self._scoped(self.tables.workflow_status),
                    self.tables.workflow_status.c.forked_from.in_(frontier),
                )
            ).all()
            next_frontier = []
            for forked_id, forked_from in rows:
                children.setdefault(forked_from, []).append(forked_id)
                if forked_id not in seen:
                    seen.add(forked_id)
                    next_frontier.append(forked_id)
            frontier = next_frontier

        # Compute each root's descendants in memory from the adjacency map.
        result: Dict[str, Set[str]] = {}
        for root in workflow_ids:
            if root in result:
                continue
            descendants: Set[str] = set()
            stack = list(children.get(root, []))
            while stack:
                node = stack.pop()
                if node != root and node not in descendants:
                    descendants.add(node)
                    stack.extend(children.get(node, []))
            result[root] = descendants
        return result

    @db_retry()
    def send_bulk(
        self,
        messages: List[SendMessage],
        *,
        serialization_type: Optional["WorkflowSerializationFormat"],
        workflow_id: Optional[str],
        function_id: Optional[int],
        function_name: str,
        send_to_forks: bool,
        step_workflow_id: Optional[str] = None,
        skip_serialization: bool = False,
        serialization: Optional[str] = None,
    ) -> None:
        """Send one or more messages in a single transaction.

        With skip_serialization, each message is already serialized, in the format
        serialization names, and is stored as it is.

        This is the single implementation underlying both `DBOS.send`/`send_bulk`
        (inside and outside a workflow) and `DBOSClient.send`/`send_bulk`. When
        called from a workflow, `workflow_id` and `function_id` identify the
        single step recording the operation, which makes it idempotent on replay;
        `function_name` is the name recorded for that step. Each message also
        provides its own idempotency via the primary key constraint on
        `message_uuid`.

        When called from inside a step, `step_workflow_id` names the enclosing workflow:
        no step is recorded, but the send lands only while the caller still owns it.

        When `send_to_forks` is set, every message is delivered not only to its
        `destination_id` but also to every workflow recursively forked from it
        (forks, forks of forks, ...) that exists at send time.
        """
        start_time = int(time.time() * 1000)
        recorded: Optional[RecordedResult] = None
        try:
            with self.engine.begin() as c:
                recorded = self._send_bulk_txn(
                    messages,
                    c,
                    serialization_type=serialization_type,
                    workflow_id=workflow_id,
                    function_id=function_id,
                    function_name=function_name,
                    send_to_forks=send_to_forks,
                    step_workflow_id=step_workflow_id,
                    skip_serialization=skip_serialization,
                    serialization=serialization,
                )
        except DBOSNonExistentWorkflowError as e:
            # A missing destination is the send's answer; the transaction has rolled back, so record it separately.
            if workflow_id is not None:
                assert function_id is not None
                self._record_operation_error(
                    workflow_id, function_id, function_name, start_time, e
                )
            raise
        if recorded is not None:
            self._raise_recorded_error(recorded)

    def send_bulk_with_connection(
        self,
        messages: List[SendMessage],
        conn: Union[sa.Connection, Session],
        *,
        serialization_type: Optional["WorkflowSerializationFormat"],
        function_name: str,
        send_to_forks: bool,
    ) -> None:
        """Send one or more messages using a caller-owned SQLAlchemy
        Connection or ORM Session.

        Does not begin, commit, rollback, or retry. The caller owns the
        transaction; the messages are not visible to their destinations until
        it commits. The connection or session must target the DBOS system
        database.
        """
        self._apply_caller_schema(conn)
        self._send_bulk_txn(
            messages,
            conn,
            serialization_type=serialization_type,
            workflow_id=None,
            function_id=None,
            function_name=function_name,
            send_to_forks=send_to_forks,
        )

    def _wake_receivers(
        self,
        conn: Union[sa.Connection, Session],
        destinations: List[str],
        topics: List[str],
    ) -> None:
        """Make SUSPENDED receivers waiting on one of topics due, for the background pass
        to re-enqueue. Runs on every send, whether or not this process uses suspend mode,
        so any sender wakes a workflow another process parked. A primary-key probe per
        destination; it matches nothing in the common case.

        The match is destinations x topics, so a batch sending A on topic X and B on
        topic Y also wakes A if it waits on Y. The spurious wake-up is harmless: the
        replayed recv finds no message and parks again."""
        ws = self.tables.workflow_status
        conn.execute(
            sa.update(ws).where(
                *self._wf_in(ws, destinations),
                ws.c.suspend_key.in_(topics),
            )
            # Status is tested here, not in WHERE, so the planner cannot scan idx_workflow_status_suspended.
            .values(
                delay_until_epoch_ms=sa.case(
                    (ws.c.status == WorkflowStatusString.SUSPENDED.value, 0),
                    else_=ws.c.delay_until_epoch_ms,
                )
            )
        )

    def _send_bulk_txn(
        self,
        messages: List[SendMessage],
        conn: Union[sa.Connection, Session],
        *,
        serialization_type: Optional["WorkflowSerializationFormat"],
        workflow_id: Optional[str],
        function_id: Optional[int],
        function_name: str,
        send_to_forks: bool,
        step_workflow_id: Optional[str] = None,
        skip_serialization: bool = False,
        serialization: Optional[str] = None,
    ) -> Optional[RecordedResult]:
        """Returns the recorded result when replaying a previously recorded send."""
        start_time = int(time.time() * 1000)

        # Reject duplicate idempotency keys
        provided_keys = [m.idempotency_key for m in messages if m.idempotency_key]
        if len(provided_keys) != len(set(provided_keys)):
            duplicates = sorted(
                {k for k in provided_keys if provided_keys.count(k) > 1}
            )
            raise DBOSException(
                f"send_bulk received duplicate idempotency keys: {', '.join(duplicates)}"
            )

        # Serialize each message once (independent of how many destinations it
        # fans out to once forks are resolved).
        prepared = [
            (
                (m, m.message, serialization)
                if skip_serialization
                else (
                    m,
                    *serialize_value(m.message, serialization_type, self.serializer),
                )
            )
            for m in messages
        ]

        if workflow_id is not None:
            assert function_id is not None
            recorded_output = self._check_operation_execution_txn(
                workflow_id, function_id, function_name, conn=conn
            )
            if recorded_output is not None:
                dbos_logger.debug(
                    f"Replaying {function_name}, id: {function_id}, messages: {len(messages)}"
                )
                return recorded_output  # Already sent before
            else:
                dbos_logger.debug(
                    f"Running {function_name}, id: {function_id}, messages: {len(messages)}"
                )

        # Expand each message to its destination set (the workflow itself plus,
        # if requested, every workflow recursively forked from it). Forks for
        # all destinations are resolved in a single bulk walk, inside the
        # transaction so the recipient set is consistent with the insert.
        fork_descendants: Dict[str, Set[str]] = {}
        if send_to_forks:
            fork_descendants = self._find_fork_descendants_txn(
                [m.destination_id for m, _, _ in prepared], conn
            )

        rows = []
        for m, serval, serialization in prepared:
            destinations = [m.destination_id]
            if send_to_forks:
                destinations.extend(
                    sorted(fork_descendants.get(m.destination_id, set()))
                )
            for dest in destinations:
                if m.idempotency_key is None:
                    message_uuid = str(generate_uuid())
                else:
                    # An idempotency key is scoped per destination: suffix it
                    # with the recipient's workflow ID. This gives each recipient
                    # a distinct, deterministic message_uuid (so a single key can
                    # fan out across forks) while replays stay idempotent, and
                    # makes the message_uuid independent of whether the send fanned
                    # out to forks.
                    message_uuid = f"{m.idempotency_key}::{dest}"
                rows.append(
                    {
                        **self._wf_values(dest, shard_key=m.shard_key),
                        "destination_uuid": dest,
                        "topic": (m.topic if m.topic is not None else _dbos_null_topic),
                        "message": serval,
                        "message_uuid": message_uuid,
                        "serialization": serialization,
                    }
                )

        try:
            if rows:
                self._insert_rows(
                    conn,
                    lambda batch: self.dialect.insert(self.tables.notifications)
                    .values(batch)
                    .on_conflict_do_nothing(
                        index_elements=self._key_conflict(
                            self.tables.notifications.c.message_uuid,
                        )
                    ),
                    rows,
                )
        except DBAPIError as dbapi_error:
            if self._is_foreign_key_violation(dbapi_error):
                raise DBOSNonExistentWorkflowError(
                    "`send` destination",
                    ", ".join(sorted({m.destination_id for m in messages})),
                )
            raise

        if rows:
            self._wake_receivers(
                conn,
                sorted({r["destination_uuid"] for r in rows}),
                sorted({r["topic"] for r in rows}),
            )

        if workflow_id is not None:
            assert function_id is not None
            output: OperationResultInternal = {
                "workflow_uuid": workflow_id,
                "function_id": function_id,
                "function_name": function_name,
                "started_at_epoch_ms": start_time,
                "output": None,
                "error": None,
                "serialization": None,
                "child_workflow_id": None,
            }
            self._record_operation_result_txn(
                output, int(time.time() * 1000), conn=conn
            )
        elif step_workflow_id is not None:
            # After the insert, in the order the recorded send locks, so they cannot deadlock.
            owner_xid = current_owner_xid(step_workflow_id)
            if owner_xid is not None:
                self._check_owner_txn(conn, step_workflow_id, owner_xid)
        return None

    @db_retry()
    def recv_setup(
        self,
        workflow_uuid: str,
        function_id: int,
        timeout_function_id: int,
        topic: Optional[str],
        timeout_seconds: float = 60,
    ) -> EventSetupResult:
        """Setup phase of recv. Returns either:
        - (True, result) if a cached result was found (OAOO replay or message already available)
        - (False, event, actual_timeout, payload, start_time) if caller must wait on the event
        """
        function_name = "DBOS.recv"
        start_time = int(time.time() * 1000)
        topic = topic if topic is not None else _dbos_null_topic

        # First, check for previous executions.
        recorded_output = self.check_operation_execution(
            workflow_uuid, function_id, function_name
        )
        if recorded_output is not None:
            dbos_logger.debug(f"Replaying recv, id: {function_id}, topic: {topic}")
            if recorded_output["output"] is not None:
                return True, deserialize_value(
                    recorded_output["output"],
                    recorded_output["serialization"],
                    self.serializer,
                )
            else:
                raise Exception("No output recorded in the last recv")
        else:
            dbos_logger.debug(f"Running recv, id: {function_id}, topic: {topic}")

        # Insert an event to the notifications map, so the listener can signal it when a message is received.
        payload, components = self._waiter(workflow_uuid, topic)
        event = LoopAwareEvent()
        # A stale local execution may already wait here; both wake, and its consume fails the ownership check.
        self.notifications_map.add(payload, event, components)

        try:
            # A recv that does not wait skips both: its consume reads the message itself and there is no deadline to resume. Its sleep ID stays reserved, so later steps keep theirs.
            actual_timeout = 0.0
            if timeout_seconds > 0:
                # Check if an unconsumed message is already in the database.
                self.recv_check(workflow_uuid, topic, event)
                # Record the durable sleep timeout
                actual_timeout = self.record_sleep(
                    workflow_uuid, timeout_function_id, timeout_seconds
                )
        except:
            self.notifications_map.pop(payload, event)
            raise

        return False, event, actual_timeout, payload, start_time

    @db_retry()
    def recv_consume(
        self,
        workflow_uuid: str,
        function_id: int,
        topic: Optional[str],
        start_time: int,
    ) -> Any:
        """Consume phase of recv. Transactionally consumes the oldest unconsumed
        message and records the operation result."""
        function_name = "DBOS.recv"
        topic = topic if topic is not None else _dbos_null_topic

        with self.engine.begin() as c:
            # Idempotency: if a prior db_retry attempt already committed, return the recorded message, not a new one.
            recorded = c.execute(
                sa.select(
                    self.tables.operation_outputs.c.output,
                    self.tables.operation_outputs.c.serialization,
                ).where(
                    *self._wf(self.tables.operation_outputs, workflow_uuid),
                    self.tables.operation_outputs.c.function_id == function_id,
                )
            ).fetchall()
            if len(recorded) > 0:
                # A stale execution must not adopt the owner's recorded message.
                owner_xid = current_owner_xid(workflow_uuid)
                if owner_xid is not None:
                    self._check_owner_txn(c, workflow_uuid, owner_xid)
                return deserialize_value(
                    recorded[0][0], recorded[0][1], self.serializer
                )

            consume_stmt = (
                sa.update(self.tables.notifications)
                .where(
                    *self._wf(
                        self.tables.notifications, workflow_uuid, "destination_uuid"
                    ),
                    self.tables.notifications.c.topic == topic,
                    self.tables.notifications.c.consumed == False,
                    self.tables.notifications.c.message_uuid
                    == (
                        sa.select(self.tables.notifications.c.message_uuid)
                        .where(
                            *self._wf(
                                self.tables.notifications,
                                workflow_uuid,
                                "destination_uuid",
                            ),
                            self.tables.notifications.c.topic == topic,
                            self.tables.notifications.c.consumed == False,
                        )
                        .order_by(self.tables.notifications.c.created_at_epoch_ms.asc())
                        .limit(1)
                        .scalar_subquery()
                    ),
                )
                .values(consumed=True, consumed_by_function_id=function_id)
                .returning(
                    self.tables.notifications.c.message,
                    self.tables.notifications.c.serialization,
                )
            )
            rows = c.execute(consume_stmt).fetchall()
            message: Any = None
            serialization: Optional[str] = None
            if len(rows) > 0:
                message = deserialize_value(rows[0][0], rows[0][1], self.serializer)
                serialization = rows[0][1]

            sermsg, serialization = serialize_value_as(
                message, serialization, self.serializer
            )
            self._record_operation_result_txn(
                {
                    "workflow_uuid": workflow_uuid,
                    "function_id": function_id,
                    "function_name": function_name,
                    "started_at_epoch_ms": start_time,
                    "output": sermsg,
                    "serialization": serialization,
                    "error": None,
                    "child_workflow_id": None,
                },
                int(time.time() * 1000),
                conn=c,
            )
        return message

    def recv_check(
        self,
        workflow_uuid: str,
        topic: Optional[str],
        event: LoopAwareEvent,
    ) -> None:
        """Poll the database directly for a pending notification and signal the event if found.
        Used as a fallback in case the notification listener thread drops a notification.
        """
        normalized_topic = topic if topic is not None else _dbos_null_topic
        try:
            # This is a polling read: run it under the polling limiter.
            with self.poll_limiter, self.engine.begin() as c:
                rows = c.execute(
                    sa.select(self.tables.notifications.c.topic).where(
                        *self._wf(
                            self.tables.notifications, workflow_uuid, "destination_uuid"
                        ),
                        self.tables.notifications.c.topic == normalized_topic,
                        self.tables.notifications.c.consumed == False,
                    )
                ).fetchall()
            if len(rows) > 0:
                event.set()
        except Exception:
            dbos_logger.warning("Fallback notification poll failed", exc_info=True)

    # The interval that recv and get_event poll on as a fallback to catch dropped notifications
    _notification_fallback_polling_interval: float = 60.0

    def _event_recheck_interval(self) -> float:
        """How long recv and get_event wait on their in-memory event before
        re-checking the database.

        With a notification listener running, the listener signals the event
        promptly and the re-check is only a safety net against dropped
        notifications. Without one (e.g. in DBOSClient, which starts a listener
        thread only when created with use_listen_notify=True), the re-check is
        the only delivery mechanism, so use the much shorter polling interval
        instead."""
        if self._listener_running:
            return self._notification_fallback_polling_interval
        return self._notification_listener_polling_interval_sec

    def run_notification_listener(self) -> None:
        """Run the notification listener, marking it active so event waits
        only re-check the database as a fallback."""
        self._listener_running = True
        self._notification_listener()

    def _signal_notification(self, channel: str, payload: str) -> None:
        """Hint that `payload` was written on `channel`; push-notification backends override to coalesce a wakeup, pollers ignore it."""
        pass

    def run_notifier(self) -> None:
        """Background loop flushing coalesced NOTIFY payloads across all channels; no-op except on push-notification backends (Postgres + L/N)."""
        pass

    def recv(
        self,
        workflow_uuid: str,
        function_id: int,
        timeout_function_id: int,
        topic: Optional[str],
        timeout_seconds: float = 60,
    ) -> Any:
        setup = self.recv_setup(
            workflow_uuid, function_id, timeout_function_id, topic, timeout_seconds
        )
        if setup[0]:
            return setup[1]
        _, event, actual_timeout, payload, start_time = setup
        try:
            deadline = time.time() + actual_timeout
            while not event.is_set():
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                event.wait(timeout=min(remaining, self._event_recheck_interval()))
                if not event.is_set():
                    self.recv_check(workflow_uuid, topic, event)
            return self.recv_consume(workflow_uuid, function_id, topic, start_time)
        finally:
            self.notifications_map.pop(payload, event)

    async def _run_event_setup_async(
        self,
        event_map: ThreadSafeEventDict,
        setup_fn: Callable[..., EventSetupResult],
        *args: Any,
    ) -> EventSetupResult:
        """Run a recv/get_event setup function in a worker thread, cleaning up
        synchronously if this coroutine is cancelled while the thread is in
        flight.

        The worker thread cannot be cancelled, so it finishes registering in
        event_map even after cancellation abandons the coroutine before its
        try/finally cleanup is in place, and that waiter would leak. So on
        cancellation, wait for the thread inline and undo its registration
        *before* re-raising CancelledError. Cleaning up inline rather than in a
        done-callback means it cannot be skipped by an event loop that shuts
        down first. If a further cancellation interrupts that wait, fall back
        to a done-callback so an impatient caller is not blocked on the thread.
        """
        setup_task = asyncio.create_task(asyncio.to_thread(setup_fn, *args))
        try:
            return await asyncio.shield(setup_task)
        except asyncio.CancelledError:

            def unregister(task: "asyncio.Task[EventSetupResult]") -> None:
                if task.cancelled() or task.exception() is not None:
                    # Setup never registered, or registered then cleaned up
                    # after its own failure; nothing to undo.
                    return
                result = task.result()
                if not result[0]:
                    event_map.pop(result[3], result[1])

            # Wait for the thread to finish, then undo its registration. A
            # second cancellation lands in the except below; an exception from
            # setup is ignored because setup already cleaned up after itself.
            try:
                await asyncio.shield(setup_task)
            except asyncio.CancelledError:
                if not setup_task.done():
                    # Cancelled again while still waiting on the thread: hand
                    # cleanup to a done-callback rather than block any longer.
                    setup_task.add_done_callback(unregister)
                    raise
            except Exception:
                pass
            unregister(setup_task)
            raise

    async def recv_async(
        self,
        workflow_uuid: str,
        function_id: int,
        timeout_function_id: int,
        topic: Optional[str],
        timeout_seconds: float = 60,
    ) -> Any:
        setup = await self._run_event_setup_async(
            self.notifications_map,
            self.recv_setup,
            workflow_uuid,
            function_id,
            timeout_function_id,
            topic,
            timeout_seconds,
        )
        if setup[0]:
            return setup[1]
        _, event, actual_timeout, payload, start_time = setup
        try:
            deadline = time.time() + actual_timeout
            while not event.is_set():
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                await event.wait_async(
                    timeout=min(remaining, self._event_recheck_interval())
                )
                if not event.is_set() and time.time() < deadline:
                    await asyncio.to_thread(
                        self.recv_check, workflow_uuid, topic, event
                    )
            return await asyncio.to_thread(
                self.recv_consume,
                workflow_uuid,
                function_id,
                topic,
                start_time,
            )
        finally:
            self.notifications_map.pop(payload, event)

    @abstractmethod
    def _notification_listener(self) -> None:
        """Listen for database notifications using database-specific mechanisms."""
        pass

    def _notification_listener_polling(self) -> None:
        """Poll for notifications and workflow events"""

        while self._run_background_processes:
            try:
                # Poll at the configured interval
                time.sleep(self._notification_listener_polling_interval_sec)

                # Check all entries in the notifications_map
                for (
                    payload,
                    (dest_uuid, topic, dest_key),
                    event,
                ) in self.notifications_map.snapshot():
                    with self.engine.begin() as conn:
                        result = conn.execute(
                            sa.select(sa.literal(1))
                            .where(
                                *self._wf(
                                    self.tables.notifications,
                                    dest_uuid,
                                    "destination_uuid",
                                    shard_key=dest_key,
                                ),
                                self.tables.notifications.c.topic == topic,
                                self.tables.notifications.c.consumed == False,
                            )
                            .limit(1)
                        )
                        if result.fetchone():
                            event.set()
                            dbos_logger.debug(f"Signaled event for {payload}")

                # Check all entries in the workflow_events_map
                for (
                    payload,
                    (workflow_uuid, key, wf_key),
                    event,
                ) in self.workflow_events_map.snapshot():
                    with self.engine.begin() as conn:
                        result = conn.execute(
                            sa.select(sa.literal(1))
                            .where(
                                *self._wf(
                                    self.tables.workflow_events,
                                    workflow_uuid,
                                    shard_key=wf_key,
                                ),
                                self.tables.workflow_events.c.key == key,
                            )
                            .limit(1)
                        )
                        if result.fetchone():
                            event.set()
                            dbos_logger.debug(f"Signaled event for {payload}")

                # Check all entries in the streams_map. A stream reader re-reads
                # at its own offset on wakeup, so any row for (workflow_uuid, key)
                # is a sufficient hint to re-check.
                for (
                    payload,
                    (workflow_uuid, key, wf_key),
                    event,
                ) in self.streams_map.snapshot():
                    with self.engine.begin() as conn:
                        result = conn.execute(
                            sa.select(sa.literal(1))
                            .where(
                                *self._wf(
                                    self.tables.streams, workflow_uuid, shard_key=wf_key
                                ),
                                self.tables.streams.c.key == key,
                            )
                            .limit(1)
                        )
                        if result.fetchone():
                            event.set()
                            dbos_logger.debug(f"Signaled event for {payload}")

            except Exception as e:
                if self._run_background_processes:
                    dbos_logger.warning(f"Notification poller error: {e}")
                    time.sleep(self._notification_listener_polling_interval_sec)

    @staticmethod
    def reset_system_database(
        database_url: str, *, truncate: bool = False, schema: Optional[str] = None
    ) -> None:
        """Reset the system database by calling the appropriate implementation.

        truncate=True empties the tables instead, keeping the migrated schema."""
        if database_url.startswith("sqlite"):
            from ._sys_db_sqlite import SQLiteSystemDatabase

            SQLiteSystemDatabase._reset_system_database(database_url, truncate=truncate)
        else:
            from ._sys_db_postgres import PostgresSystemDatabase

            if PostgresSystemDatabase.holds_sharded_schema(database_url):
                raise DBOSException(_SHARDED_RESET_REFUSED)
            PostgresSystemDatabase._reset_system_database(
                database_url, truncate=truncate, schema=schema
            )

    @db_retry()
    def record_sleep(
        self,
        workflow_uuid: str,
        function_id: int,
        seconds: float,
        *,
        project_completion_time: bool = False,
    ) -> float:
        """Checkpoint a durable sleep, returning the seconds still left to wait.

        The row precedes the sleep because it stores the wake time recovery resumes
        from. `project_completion_time` records that wake time as the completion, so
        the duration is the sleep; callers registering a timeout they may abandon
        early (recv, get_event) leave it off and record an instant.
        """
        function_name = "DBOS.sleep"
        start_time = int(time.time() * 1000)
        recorded_output = self.check_operation_execution(
            workflow_uuid, function_id, function_name
        )
        end_time: float
        if recorded_output is not None:
            dbos_logger.debug(f"Replaying sleep, id: {function_id}, seconds: {seconds}")
            assert recorded_output["output"] is not None, "no recorded end time"
            end_time = cast(
                float,
                deserialize_value(
                    recorded_output["output"],
                    recorded_output["serialization"],
                    self.serializer,
                ),
            )
        else:
            dbos_logger.debug(f"Running sleep, id: {function_id}, seconds: {seconds}")
            end_time = time.time() + seconds
            self.record_operation_result(
                {
                    "workflow_uuid": workflow_uuid,
                    "function_id": function_id,
                    "function_name": function_name,
                    "started_at_epoch_ms": start_time,
                    "output": DBOSPortableJSON.serialize(end_time),
                    "error": None,
                    "serialization": DBOSPortableJSON.name(),
                    "child_workflow_id": None,
                },
                completed_at_epoch_ms=(
                    int(end_time * 1000) if project_completion_time else None
                ),
            )
        return max(0, end_time - time.time())

    @db_retry()
    def set_event_from_workflow(
        self,
        workflow_uuid: str,
        function_id: int,
        key: str,
        message: Any,
        *,
        serialization_type: WorkflowSerializationFormat,
    ) -> None:
        serval, serialization = serialize_value(
            message,
            serialization_type,
            self.serializer,
        )
        function_name = "DBOS.setEvent"
        start_time = int(time.time() * 1000)
        with self.engine.begin() as c:
            recorded_output = self._check_operation_execution_txn(
                workflow_uuid, function_id, function_name, conn=c
            )
            if recorded_output is not None:
                dbos_logger.debug(f"Replaying set_event, id: {function_id}, key: {key}")
                self._raise_recorded_error(recorded_output)
                return  # Already sent before
            else:
                dbos_logger.debug(f"Running set_event, id: {function_id}, key: {key}")
            c.execute(
                self.dialect.insert(self.tables.workflow_events)
                .values(
                    **self._wf_values(workflow_uuid),
                    workflow_uuid=workflow_uuid,
                    key=key,
                    value=serval,
                    serialization=serialization,
                )
                .on_conflict_do_update(
                    index_elements=self._key_conflict("workflow_uuid", "key"),
                    set_={
                        "value": serval,
                        "serialization": serialization,
                    },
                )
            )
            c.execute(
                self.dialect.insert(self.tables.workflow_events_history)
                .values(
                    **self._wf_values(workflow_uuid),
                    workflow_uuid=workflow_uuid,
                    function_id=function_id,
                    key=key,
                    value=serval,
                    serialization=serialization,
                )
                .on_conflict_do_update(
                    index_elements=self._key_conflict(
                        "workflow_uuid", "key", "function_id"
                    ),
                    set_={
                        "value": serval,
                        "serialization": serialization,
                    },
                )
            )
            output: OperationResultInternal = {
                "workflow_uuid": workflow_uuid,
                "function_id": function_id,
                "function_name": function_name,
                "started_at_epoch_ms": start_time,
                "output": None,
                "error": None,
                "serialization": None,
                "child_workflow_id": None,
            }
            self._record_operation_result_txn(output, int(time.time() * 1000), conn=c)
        # Notify only after commit, so a woken get_event sees the value.
        self._signal_notification(
            _dbos_workflow_events_channel, f"{workflow_uuid}::{key}"
        )

    @db_retry()
    def set_event_from_step(
        self,
        workflow_uuid: str,
        function_id: int,
        key: str,
        message: Any,
        *,
        serialization_type: WorkflowSerializationFormat,
    ) -> None:
        serval, serialization = serialize_value(
            message,
            serialization_type,
            self.serializer,
        )
        owner_xid = current_owner_xid(workflow_uuid)

        with self.engine.begin() as c:
            c.execute(
                self.dialect.insert(self.tables.workflow_events)
                .values(
                    **self._wf_values(workflow_uuid),
                    workflow_uuid=workflow_uuid,
                    key=key,
                    value=serval,
                    serialization=serialization,
                )
                .on_conflict_do_update(
                    index_elements=self._key_conflict("workflow_uuid", "key"),
                    set_={
                        "value": serval,
                        "serialization": serialization,
                    },
                )
            )
            c.execute(
                self.dialect.insert(self.tables.workflow_events_history)
                .values(
                    **self._wf_values(workflow_uuid),
                    workflow_uuid=workflow_uuid,
                    function_id=function_id,
                    key=key,
                    value=serval,
                    serialization=serialization,
                )
                .on_conflict_do_update(
                    index_elements=self._key_conflict(
                        "workflow_uuid", "key", "function_id"
                    ),
                    set_={
                        "value": serval,
                        "serialization": serialization,
                    },
                )
            )
            # After the writes, in the order the workflow-level writes lock, so they cannot deadlock.
            if owner_xid is not None:
                self._check_owner_txn(c, workflow_uuid, owner_xid)
        # Notify only after commit, so a woken get_event sees the value.
        self._signal_notification(
            _dbos_workflow_events_channel, f"{workflow_uuid}::{key}"
        )

    def _object_state_owner(self) -> str:
        # Only a launched DBOS touches object state, and every DBOS application has a name.
        assert self.app_name is not None
        return self.app_name

    def _object_state_where(
        self, object_name: str, object_id: str
    ) -> List[sa.ColumnElement[bool]]:
        """One durable object's state rows, scoped to this application."""
        t = self.tables.durable_object_state
        return [
            t.c.application_name == self._object_state_owner(),
            t.c.object_name == object_name,
            t.c.object_id == object_id,
        ]

    def _read_object_state_txn(
        self, c: sa.Connection, object_name: str, object_id: str, keys: List[str]
    ) -> Tuple[Dict[str, Any], bool]:
        """The values stored under keys, read in one statement, and whether any is stored natively."""
        if not keys:
            return {}, False
        t = self.tables.durable_object_state
        rows = c.execute(
            sa.select(t.c.key, t.c.value, t.c.serialization).where(
                *self._object_state_where(object_name, object_id),
                t.c.key.in_(keys),
            )
        ).fetchall()
        values = {
            row[0]: deserialize_value(row[1], row[2], self.serializer) for row in rows
        }
        return values, any(row[2] == DBOSDefaultSerializer.name() for row in rows)

    def _read_object_state_keys_txn(
        self, c: sa.Connection, object_name: str, object_id: str
    ) -> List[str]:
        t = self.tables.durable_object_state
        rows = c.execute(
            sa.select(t.c.key).where(*self._object_state_where(object_name, object_id))
        ).fetchall()
        # Sorted in Python, so the order doesn't depend on the database's collation.
        return sorted(row[0] for row in rows)

    @db_retry()
    def get_object_state(
        self, object_name: str, object_id: str, keys: List[str]
    ) -> Dict[str, Any]:
        with self.engine.begin() as c:
            return self._read_object_state_txn(c, object_name, object_id, keys)[0]

    @db_retry()
    def get_object_state_keys(self, object_name: str, object_id: str) -> List[str]:
        with self.engine.begin() as c:
            return self._read_object_state_keys_txn(c, object_name, object_id)

    def get_object_state_from_workflow(
        self,
        workflow_uuid: str,
        function_id: int,
        function_name: str,
        object_name: str,
        object_id: str,
        keys: List[str],
    ) -> Dict[str, Any]:
        """Read state and record it as the workflow's step, in one transaction."""
        native = False

        def read(c: sa.Connection) -> Dict[str, Any]:
            nonlocal native
            values, native = self._read_object_state_txn(
                c, object_name, object_id, keys
            )
            return values

        # A native value is checkpointed natively: the app's serializer may not encode what it decoded to.
        return self.call_txn_as_step(
            workflow_uuid,
            function_id,
            function_name,
            read,
            record_as=lambda: DBOSDefaultSerializer.name() if native else None,
        )

    def get_object_state_keys_from_workflow(
        self,
        workflow_uuid: str,
        function_id: int,
        function_name: str,
        object_name: str,
        object_id: str,
    ) -> List[str]:
        """List state keys and record them as the workflow's step, in one transaction."""
        return self.call_txn_as_step(
            workflow_uuid,
            function_id,
            function_name,
            lambda c: self._read_object_state_keys_txn(c, object_name, object_id),
        )

    def _write_object_state_txn(
        self,
        c: sa.Connection,
        object_name: str,
        object_id: str,
        *,
        values: Optional[Dict[str, Tuple[Optional[str], str]]],
        clear_keys: Optional[List[str]],
        clear_all: bool,
    ) -> None:
        """Apply one state operation; values are already serialized as (value, serialization)."""
        t = self.tables.durable_object_state
        where = self._object_state_where(object_name, object_id)
        if clear_all:
            c.execute(sa.delete(t).where(*where))
        if clear_keys:
            c.execute(sa.delete(t).where(*where, t.c.key.in_(clear_keys)))
        if values:
            now = int(time.time() * 1000)
            stmt = self.dialect.insert(t).values(
                [
                    {
                        "application_name": self._object_state_owner(),
                        "object_name": object_name,
                        "object_id": object_id,
                        "key": key,
                        "value": serval,
                        "serialization": serialization,
                        "updated_at": now,
                    }
                    # In key order, so concurrent writers lock rows in one order instead of deadlocking.
                    for key, (serval, serialization) in sorted(values.items())
                ]
            )
            c.execute(
                stmt.on_conflict_do_update(
                    index_elements=[
                        "application_name",
                        "object_name",
                        "object_id",
                        "key",
                    ],
                    set_={
                        "value": stmt.excluded.value,
                        "serialization": stmt.excluded.serialization,
                        "updated_at": stmt.excluded.updated_at,
                    },
                )
            )

    def _serialize_object_state(
        self,
        values: Optional[Dict[str, Any]],
        serialization_type: WorkflowSerializationFormat,
    ) -> Optional[Dict[str, Tuple[Optional[str], str]]]:
        if values is None:
            return None
        # DEFAULT is the configured serializer, not the workflow's format: state outlives any one workflow.
        return {
            key: serialize_value(value, serialization_type, self.serializer)
            for key, value in values.items()
        }

    @db_retry()
    def write_object_state_from_workflow(
        self,
        workflow_uuid: str,
        function_id: int,
        function_name: str,
        object_name: str,
        object_id: str,
        *,
        values: Optional[Dict[str, Any]] = None,
        clear_keys: Optional[List[str]] = None,
        clear_all: bool = False,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """Apply a state operation and record it as the workflow's step, in one transaction."""
        serialized = self._serialize_object_state(values, serialization_type)
        start_time = int(time.time() * 1000)
        with self.engine.begin() as c:
            recorded_output = self._check_operation_execution_txn(
                workflow_uuid, function_id, function_name, conn=c
            )
            if recorded_output is not None:
                self._raise_recorded_error(recorded_output)
                return
            self._write_object_state_txn(
                c,
                object_name,
                object_id,
                values=serialized,
                clear_keys=clear_keys,
                clear_all=clear_all,
            )
            output: OperationResultInternal = {
                "workflow_uuid": workflow_uuid,
                "function_id": function_id,
                "function_name": function_name,
                "started_at_epoch_ms": start_time,
                "output": None,
                "error": None,
                "serialization": None,
                "child_workflow_id": None,
            }
            self._record_operation_result_txn(output, int(time.time() * 1000), conn=c)

    @db_retry()
    def write_object_state(
        self,
        object_name: str,
        object_id: str,
        *,
        values: Optional[Dict[str, Any]] = None,
        clear_keys: Optional[List[str]] = None,
        clear_all: bool = False,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
        owner_workflow_id: Optional[str] = None,
    ) -> None:
        """Apply a state operation outside a workflow; from a step, owner_workflow_id guards it."""
        serialized = self._serialize_object_state(values, serialization_type)
        owner_xid = (
            current_owner_xid(owner_workflow_id)
            if owner_workflow_id is not None
            else None
        )
        with self.engine.begin() as c:
            self._write_object_state_txn(
                c,
                object_name,
                object_id,
                values=serialized,
                clear_keys=clear_keys,
                clear_all=clear_all,
            )
            if owner_workflow_id is not None and owner_xid is not None:
                self._check_owner_txn(c, owner_workflow_id, owner_xid)

    @db_retry()
    def get_all_events(self, workflow_id: str) -> Dict[str, Any]:
        """
        Get all events currently present for a workflow ID.

        Args:
            workflow_id: The workflow UUID to get events for

        Returns:
            A dictionary mapping event keys to their deserialized values
        """
        with self._observability_query() as c:
            rows = c.execute(
                sa.select(
                    self.tables.workflow_events.c.key,
                    self.tables.workflow_events.c.value,
                    self.tables.workflow_events.c.serialization,
                ).where(*self._wf(self.tables.workflow_events, workflow_id))
            ).fetchall()

        events: Dict[str, Any] = {}
        for row in rows:
            key = row[0]
            value = deserialize_value(row[1], row[2], self.serializer)
            events[key] = value

        return events

    @db_retry()
    def get_event_setup(
        self,
        target_uuid: str,
        key: str,
        timeout_seconds: float = 60,
        caller_ctx: Optional[GetEventWorkflowContext] = None,
    ) -> EventSetupResult:
        """Setup phase of get_event. Returns either:
        - (True, result) if a cached result was found (OAOO replay)
        - (False, event, actual_timeout, payload, start_time) if caller must wait on the event
        """
        function_name = "DBOS.getEvent"
        start_time = int(time.time() * 1000)

        # Check for previous executions only if it's in a workflow
        if caller_ctx is not None:
            recorded_output = self.check_operation_execution(
                caller_ctx["workflow_uuid"], caller_ctx["function_id"], function_name
            )
            if recorded_output is not None:
                dbos_logger.debug(
                    f"Replaying get_event, id: {caller_ctx['function_id']}, key: {key}"
                )
                if recorded_output["output"] is not None:
                    return True, deserialize_value(
                        recorded_output["output"],
                        recorded_output["serialization"],
                        self.serializer,
                    )
                else:
                    raise Exception("No output recorded in the last get_event")
            else:
                dbos_logger.debug(
                    f"Running get_event, id: {caller_ctx['function_id']}, key: {key}"
                )

        payload, components = self._waiter(target_uuid, key)
        event = LoopAwareEvent()
        self.workflow_events_map.add(payload, event, components)

        try:
            # As in recv, a get_event that does not wait skips both steps.
            actual_timeout = timeout_seconds
            if timeout_seconds > 0:
                # Check if the key is already in the database
                self.get_event_check(target_uuid, key, event)
                # Record the durable sleep timeout
                if caller_ctx is not None:
                    actual_timeout = self.record_sleep(
                        caller_ctx["workflow_uuid"],
                        caller_ctx["timeout_function_id"],
                        timeout_seconds,
                    )
        except:
            self.workflow_events_map.pop(payload, event)
            raise

        return False, event, actual_timeout, payload, start_time

    @db_retry()
    def get_event_consume(
        self,
        target_uuid: str,
        key: str,
        start_time: int,
        caller_ctx: Optional[GetEventWorkflowContext] = None,
        skip_serialization: bool = False,
    ) -> Any:
        """Consume phase of get_event. Reads the value from the database
        and records the operation result if in a workflow.

        With skip_serialization, returns the stored value and its format, or None for
        an event that is not set."""
        function_name = "DBOS.getEvent"

        with self.engine.begin() as c:
            rows = c.execute(
                sa.select(
                    self.tables.workflow_events.c.value,
                    self.tables.workflow_events.c.serialization,
                ).where(
                    *self._wf(self.tables.workflow_events, target_uuid),
                    self.tables.workflow_events.c.key == key,
                )
            ).fetchall()

        if skip_serialization:
            return (rows[0][0], rows[0][1]) if len(rows) > 0 else None
        value: Any = None
        serialization: Optional[str] = None
        if len(rows) > 0:
            serialization = rows[0][1]
            value = deserialize_value(rows[0][0], serialization, self.serializer)

        # Record the output if it's in a workflow
        if caller_ctx is not None:
            serval, serialization = serialize_value_as(
                value, serialization, self.serializer
            )
            self.record_operation_result(
                {
                    "workflow_uuid": caller_ctx["workflow_uuid"],
                    "function_id": caller_ctx["function_id"],
                    "function_name": function_name,
                    "started_at_epoch_ms": start_time,
                    "output": serval,
                    "serialization": serialization,
                    "error": None,
                    "child_workflow_id": None,
                }
            )
        return value

    def get_event_check(
        self,
        target_uuid: str,
        key: str,
        event: LoopAwareEvent,
    ) -> None:
        """Poll the database directly for a workflow event and signal the event if found.
        Used as a fallback in case the notification listener thread drops a notification.
        """
        try:
            # This is a polling read: run it under the polling limiter.
            with self.poll_limiter, self.engine.begin() as c:
                rows = c.execute(
                    sa.select(
                        self.tables.workflow_events.c.value,
                    ).where(
                        *self._wf(self.tables.workflow_events, target_uuid),
                        self.tables.workflow_events.c.key == key,
                    )
                ).fetchall()
            if len(rows) > 0:
                event.set()
        except Exception:
            dbos_logger.warning("Fallback workflow event poll failed", exc_info=True)

    def get_event(
        self,
        target_uuid: str,
        key: str,
        timeout_seconds: float = 60,
        caller_ctx: Optional[GetEventWorkflowContext] = None,
    ) -> Any:
        setup = self.get_event_setup(target_uuid, key, timeout_seconds, caller_ctx)
        if setup[0]:
            return setup[1]
        _, event, actual_timeout, payload, start_time = setup
        try:
            deadline = time.time() + actual_timeout
            while not event.is_set():
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                event.wait(timeout=min(remaining, self._event_recheck_interval()))
                if not event.is_set():
                    self.get_event_check(target_uuid, key, event)
            return self.get_event_consume(target_uuid, key, start_time, caller_ctx)
        finally:
            self.workflow_events_map.pop(payload, event)

    async def get_event_async(
        self,
        target_uuid: str,
        key: str,
        timeout_seconds: float = 60,
        caller_ctx: Optional[GetEventWorkflowContext] = None,
    ) -> Any:
        setup = await self._run_event_setup_async(
            self.workflow_events_map,
            self.get_event_setup,
            target_uuid,
            key,
            timeout_seconds,
            caller_ctx,
        )
        if setup[0]:
            return setup[1]
        _, event, actual_timeout, payload, start_time = setup
        try:
            deadline = time.time() + actual_timeout
            while not event.is_set():
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                await event.wait_async(
                    timeout=min(remaining, self._event_recheck_interval())
                )
                if not event.is_set() and time.time() < deadline:
                    await asyncio.to_thread(
                        self.get_event_check, target_uuid, key, event
                    )
            return await asyncio.to_thread(
                self.get_event_consume,
                target_uuid,
                key,
                start_time,
                caller_ctx,
            )
        finally:
            self.workflow_events_map.pop(payload, event)

    def _queue_pending_filter(self, queue_name: str) -> sa.ColumnElement[bool]:
        """Workflows of this queue already running, which every worker counts against
        the queue's concurrency limits."""
        ws = self.tables.workflow_status
        return sa.and_(
            *self._scoped(ws),
            ws.c.queue_name == queue_name,
            ws.c.status == WorkflowStatusString.PENDING.value,
            self._in_flight_status_prover(),
            self._name_filter(ws.c.application_name, self.app_name),
        )

    @db_retry()
    def count_pending_queue_workflows(self, queue_name: str) -> int:
        """How many of this queue's workflows are running across every worker."""
        ws = self.tables.workflow_status
        query = (
            sa.select(sa.func.count())
            .select_from(ws)
            .where(self._queue_pending_filter(queue_name))
        )
        with self.engine.begin() as c:
            return c.execute(query).scalar() or 0

    @db_retry()
    def get_claimed_workflows(self, queue_name: str, owner_xid: str) -> List[str]:
        """Workflows a claim under owner_xid left PENDING, for a claim whose commit reply was lost."""
        ws = self.tables.workflow_status
        with self.engine.begin() as c:
            rows = c.execute(
                sa.select(ws.c.workflow_uuid)
                .where(self._queue_pending_filter(queue_name))
                .where(ws.c.owner_xid == owner_xid)
                .order_by(ws.c.priority.asc(), ws.c.created_at.asc())
            ).fetchall()
        return [row[0] for row in rows]

    @db_retry()
    def get_queue_partitions(self, queue_name: str) -> List[str]:
        """
        Get all unique partition names associated with a queue for ENQUEUED workflows.

        Args:
            queue_name: The name of the queue to get partitions for

        Returns:
            A list of unique partition names for the queue
        """
        # Recursive-CTE loose index scan: neither Postgres nor SQLite can skip to the
        # next distinct value inside a plain SELECT DISTINCT, which degenerates into a
        # scan of every ENQUEUED row. Each iteration here is instead one index seek on
        # idx_workflow_status_partition_dequeue_v3, so cost scales with the number of
        # partitions rather than the backlog depth.
        ws = self.tables.workflow_status
        base_filter = sa.and_(
            *self._scoped(ws),
            ws.c.queue_name == queue_name,
            ws.c.status == WorkflowStatusString.ENQUEUED.value,
            self._in_flight_status_prover(),
            # Only partitions this application can actually dequeue from.
            self._name_filter(ws.c.application_name, self.app_name),
        )
        partitions = (
            sa.select(sa.func.min(ws.c.queue_partition_key).label("pk"))
            .where(base_filter)
            .where(ws.c.queue_partition_key.isnot(None))
            .cte("partitions", recursive=True)
        )
        # Next key strictly after the previous one; > implies IS NOT NULL.
        next_pk = (
            sa.select(sa.func.min(ws.c.queue_partition_key))
            .where(base_filter)
            .where(ws.c.queue_partition_key > partitions.c.pk)
            .scalar_subquery()
        )
        partitions = partitions.union_all(
            sa.select(next_pk).where(partitions.c.pk.isnot(None))
        )
        query = sa.select(partitions.c.pk).where(partitions.c.pk.isnot(None))
        with self.engine.begin() as c:
            rows = c.execute(query).fetchall()
            return [row[0] for row in rows]

    @contextmanager
    def _keyless_connection(self) -> Generator[sa.Connection, None, None]:
        """A transaction for one statement not confined to a shard key. A sharded
        system database runs it outside a transaction instead: a router holds a
        connection on every shard such a statement reaches until the transaction ends.
        """
        with self.engine.begin() as c:
            yield c

    @contextmanager
    def background_job_lock(
        self, job_name: str
    ) -> Generator[Optional[Callable[[], None]], None, None]:
        """Try the lock letting one of this application's processes run a background job at a
        time, yielding None if refused, else a call renewing it in place; held until the block exits.
        """
        yield lambda: None

    def transition_delayed_workflows(self) -> None:
        """Transition DELAYED workflows whose delay has expired to ENQUEUED.

        For debounced workflows, clear the deduplication_id in the same atomic
        update: the ID is a debounce key held only while the workflow is DELAYED,
        so a later debounce with the same key starts a fresh workflow instead of
        bouncing this one (which is now committed to running).
        """
        now_ms = int(time.time() * 1000)
        with self._keyless_connection() as c:
            c.execute(
                sa.update(self.tables.workflow_status)
                .where(
                    # A generic Postgres plan needs the literal to match idx_workflow_status_delayed.
                    self.tables.workflow_status.c.status
                    == sa.literal_column(f"'{WorkflowStatusString.DELAYED.value}'")
                )
                # Strict: stored times are truncated to the millisecond.
                .where(self.tables.workflow_status.c.delay_until_epoch_ms < now_ms)
                # Only what this application would dequeue: a peer's debounce key is not ours to clear.
                .where(
                    self._name_filter(
                        self.tables.workflow_status.c.application_name, self.app_name
                    )
                )
                .values(
                    status=WorkflowStatusString.ENQUEUED.value,
                    deduplication_id=sa.case(
                        (
                            self.tables.workflow_status.c.is_debounced == True,
                            None,
                        ),
                        else_=self.tables.workflow_status.c.deduplication_id,
                    ),
                )
            )

    def cancel_timed_out_workflows(self, limit: int) -> list[str]:
        """Cancel up to limit of this application's active workflows whose deadline has passed.
        Returns the IDs of the workflows cancelled."""
        ws = self.tables.workflow_status
        now_ms = int(time.time() * 1000)
        timed_out = (
            sa.select(ws.c.workflow_uuid)
            .where(
                # Literals, so SQLite's prover matches idx_workflow_status_deadline_v2's IN predicate.
                ws.c.status.in_(
                    [
                        sa.literal_column(f"'{WorkflowStatusString.ENQUEUED.value}'"),
                        sa.literal_column(f"'{WorkflowStatusString.PENDING.value}'"),
                        sa.literal_column(f"'{WorkflowStatusString.DELAYED.value}'"),
                        sa.literal_column(f"'{WorkflowStatusString.SUSPENDED.value}'"),
                    ]
                ),
                ws.c.workflow_deadline_epoch_ms.isnot(None),
                # Strict: stored times are truncated to the millisecond.
                ws.c.workflow_deadline_epoch_ms < now_ms,
                self._name_filter(ws.c.application_name, self.app_name),
            )
            .order_by(ws.c.workflow_deadline_epoch_ms)
            .limit(limit)
            # A row a dequeue or a peer's sweep holds is left for the next sweep.
            .with_for_update(skip_locked=True)
        )
        with self.engine.begin() as c:
            cancelled_at = self._now_ms_sql()
            rows = c.execute(
                sa.update(ws)
                .where(ws.c.workflow_uuid.in_(timed_out))
                .values(
                    status=WorkflowStatusString.CANCELLED.value,
                    owner_xid=None,
                    deduplication_id=None,
                    suspend_key=None,
                    started_at_epoch_ms=None,
                    updated_at=cancelled_at,
                    completed_at=cancelled_at,
                    **self._archive_values(),
                )
                .returning(*(self._waiter_returning() or [ws.c.workflow_uuid]))
            ).fetchall()
            self._wake_result_waiters_txn(c, list(rows))
        return [row[0] for row in rows]

    def dequeue_scopes(self, queue_name: str) -> List[Optional[str]]:
        """Scopes a queue's workers dequeue from in turn; one unkeyed scope unless sharded."""
        return [None]

    @db_retry()
    def poll_queue(
        self,
        queue: "Queue",
        has_room: Optional[Callable[["Queue"], bool]] = None,
    ) -> Tuple[Optional["Queue"], List[Optional[str]]]:
        """An unsharded worker's per-poll reads in one transaction: the reloaded config (None once
        deleted) and its dequeue scopes, none while nothing is enqueued or has_room(config) is false.
        """
        ws = self.tables.workflow_status
        with self.engine.begin() as c:
            latest: Optional["Queue"] = queue
            if queue.database_backed_queue:
                latest = self.get_queue(queue.name, conn=c)
            if latest is None:
                return None, []
            # A full worker would claim nothing, so skip the probe.
            if has_room is not None and not has_room(latest):
                return latest, []
            # Every dequeue claims only rows matching this, so no row means nothing to claim.
            enqueued = c.execute(
                sa.select(sa.literal(1))
                .where(*self._scoped(ws))
                .where(ws.c.queue_name == queue.name)
                .where(ws.c.status == WorkflowStatusString.ENQUEUED.value)
                .where(self._in_flight_status_prover())
                .where(self._name_filter(ws.c.application_name, self.app_name))
                # Index order keeps Postgres on the in-flight index; a bare LIMIT 1 can bet on a sequential scan when other queues hold ENQUEUED rows.
                .order_by(ws.c.priority.asc(), ws.c.created_at.asc())
                .limit(1)
            ).first()
            return latest, [None] if enqueued is not None else []

    def is_lock_conflict(self, error: DBAPIError) -> bool:
        """Whether a dequeue failed because another worker holds the rows it needs."""
        return sqlstate(error.orig) == "55P03"

    def is_serialization_conflict(self, error: DBAPIError) -> bool:
        """Whether a dequeue failed on a serialization conflict with a concurrent one."""
        return sqlstate(error.orig) == "40001"

    def _is_latest_version(
        self, app_version: str, c: Optional[sa.Connection] = None
    ) -> bool:
        """Whether app_version is this application's latest registered version, or none is registered."""
        if c is None:
            with self.engine.begin() as c:
                return self._is_latest_version(app_version, c)
        # Own plus unclaimed: a named peer's deploy must not demote this one.
        latest = self._latest_application_version(c, self.app_name)
        return latest is None or latest.version_name == app_version

    @contextmanager
    def _begin(self, isolation: Optional[str]) -> Generator[sa.Connection, None, None]:
        with self.engine.connect() as c:
            if isolation is not None:
                c.execution_options(isolation_level=isolation)
            with c.begin():
                yield c

    def start_queued_workflows(
        self,
        queue: "Queue",
        executor_id: str,
        app_version: str,
        queue_partition_key: Optional[str],
        local_running_count: int = 0,
        partition_local_running_count: int = 0,
        *,
        owner_xid: Optional[str] = None,
        is_latest_version: Optional[bool] = None,
    ) -> Tuple[List[str], Optional[DequeueStopReason]]:
        """Claim this queue's next workflows, plus the limit that left no room to claim any
        (None if every limit had room)."""
        ws = self.tables.workflow_status
        # Read the queue's cached private fields, not its accessors, which would re-fetch a database-backed queue. _concurrency is the queue-wide (global) limit.
        # Shares a concurrency or limiter budget with other executors
        has_shared_budget = (
            queue._concurrency is not None
            or queue._partition_concurrency is not None
            or queue._limiter is not None
            or queue._partition_limiter is not None
        )
        # Shares a concurrency or limiter budget with other executors and other partitions: lock the whole queue
        has_write_skew = queue_partition_key is not None and (
            queue._concurrency is not None or queue._limiter is not None
        )

        # Compute max_tasks under every flow control limit enforced on this queue
        max_tasks = sys.maxsize

        # This worker's own limits need no database, so a full worker returns before taking the claim lock a peer could use.
        if queue._worker_concurrency is not None:
            # Use the in-memory registry for this worker's running count — avoids a DB round trip.
            max_tasks = min(
                max_tasks, max(0, queue._worker_concurrency - local_running_count)
            )
            if max_tasks <= 0:
                return [], "worker_concurrency"
        if queue._partition_worker_concurrency is not None:
            max_tasks = min(
                max_tasks,
                max(
                    0,
                    queue._partition_worker_concurrency - partition_local_running_count,
                ),
            )
            if max_tasks <= 0:
                return [], "partition_worker_concurrency"

        # A sharded database keeps the version row under another key, which the claim's transaction cannot span.
        if is_latest_version is None and self.sharded:
            is_latest_version = self._is_latest_version(app_version)
        # Row locks only collide when claimers see the same queue head, so serialize claims on the budget's scope.
        use_claim_lock = has_shared_budget and self._uses_claim_locks()
        # READ COMMITTED by default: under a claim lock, each statement then sees the previous holder's commit.
        isolation: Optional[str] = None
        if (
            self.engine.dialect.name == "postgresql"
            and has_shared_budget
            and not use_claim_lock
        ):
            # CockroachDB, without advisory locks: SERIALIZABLE aborts claimers that spend the same budget.
            isolation = "SERIALIZABLE"
        with self._begin(isolation) as c:
            if self.engine.dialect.name == "sqlite" and has_shared_budget:
                # pysqlite would run the budget reads in autocommit, letting workers overspend a shared budget.
                driver_conn = c.connection.driver_connection
                if driver_conn is not None and not driver_conn.in_transaction:
                    c.execute(sa.text("BEGIN IMMEDIATE"))
            if use_claim_lock:
                acquired = self._claim_lock(
                    c, queue.name, None if has_write_skew else queue_partition_key
                )
                if acquired is None:
                    return [], None
                if not acquired:
                    # Another worker is claiming from this scope, so it still has work; the next poll retries.
                    return [], "claim_lock"

            def rate_limit_remaining(
                limiter: "QueueRateLimit", partition_scoped: bool
            ) -> int:
                """Slots left in this limiter's rolling window, at the scope it applies to."""
                query = (
                    sa.select(sa.func.count())
                    .select_from(ws)
                    .where(*self._scoped(ws))
                    .where(ws.c.queue_name == queue.name)
                    .where(ws.c.rate_limited == sa.literal_column("TRUE"))
                    .where(
                        ws.c.status.notin_(
                            [
                                WorkflowStatusString.ENQUEUED.value,
                                WorkflowStatusString.DELAYED.value,
                            ]
                        )
                    )
                    # Database clock on both sides, as the claim stamps started_at_epoch_ms with it.
                    .where(
                        ws.c.started_at_epoch_ms
                        > self._now_ms_sql() - int(limiter["period"] * 1000)
                    )
                    # Count only what this application would dequeue, matching the select below.
                    .where(self._name_filter(ws.c.application_name, self.app_name))
                )
                if partition_scoped:
                    query = query.where(ws.c.queue_partition_key == queue_partition_key)
                return limiter["limit"] - (c.execute(query).scalar() or 0)

            def pending_count(partition_scoped: bool) -> int:
                """Workflows already running, which peer workers count against too.

                Kept as its own query per scope: the partition-scoped predicate rides
                idx_workflow_status_partition_dequeue_v3, which a queue-wide scan loses.
                """
                query = (
                    sa.select(sa.func.count())
                    .select_from(ws)
                    .where(self._queue_pending_filter(queue.name))
                )
                if partition_scoped:
                    query = query.where(ws.c.queue_partition_key == queue_partition_key)
                return c.execute(query).scalar() or 0

            if queue._limiter is not None:
                # Bound the claim by the limiter's remaining slots so a backlogged queue locks only what it can start.
                max_tasks = min(max_tasks, rate_limit_remaining(queue._limiter, False))
                if max_tasks <= 0:
                    return [], "limiter"
            if queue._partition_limiter is not None:
                max_tasks = min(
                    max_tasks, rate_limit_remaining(queue._partition_limiter, True)
                )
                if max_tasks <= 0:
                    return [], "partition_limiter"

            if queue._concurrency is not None:
                # Global concurrency still requires a DB query since other workers may be running workflows too.
                global_pending_workflows = pending_count(False)
                DebugTriggers.debug_trigger_point(
                    DebugTriggers.DEBUG_TRIGGER_QUEUE_CONCURRENCY_AFTER_BUDGET_READ
                )
                if global_pending_workflows > queue._concurrency:
                    dbos_logger.warning(
                        f"The total number of pending workflows ({global_pending_workflows}) on queue {queue.name} exceeds the global concurrency limit ({queue._concurrency})"
                    )
                max_tasks = min(
                    max_tasks,
                    max(0, queue._concurrency - global_pending_workflows),
                )
                if max_tasks <= 0:
                    return [], "concurrency"
            if queue._partition_concurrency is not None:
                partition_pending_workflows = pending_count(True)
                if partition_pending_workflows > queue._partition_concurrency:
                    dbos_logger.warning(
                        f"The total number of pending workflows ({partition_pending_workflows}) on partition {queue_partition_key} of queue {queue.name} exceeds the partition concurrency limit ({queue._partition_concurrency})"
                    )
                max_tasks = min(
                    max_tasks,
                    max(0, queue._partition_concurrency - partition_pending_workflows),
                )
                if max_tasks <= 0:
                    return [], "partition_concurrency"

            if is_latest_version is None:
                is_latest_version = self._is_latest_version(app_version, c)
            version_predicate = (
                self.tables.workflow_status.c.application_version == app_version
            )
            if is_latest_version:
                version_predicate = sa.or_(
                    self.tables.workflow_status.c.application_version == app_version,
                    self.tables.workflow_status.c.application_version.is_(None),
                )

            # Retrieve the first max_tasks workflows in the queue.
            # Only dequeue workflows of the local version; version-less ones only when this worker runs the latest version.
            # A rate limit is a global budget like concurrency: skip_locked would hand a peer
            # disjoint rows, letting it spend the same budget against its own pre-claim snapshot.
            skip_locks = not has_shared_budget
            query = (
                sa.select(
                    self.tables.workflow_status.c.workflow_uuid,
                )
                .select_from(self.tables.workflow_status)
                .where(*self._scoped(self.tables.workflow_status))
                .where(self.tables.workflow_status.c.queue_name == queue.name)
                .where(
                    self.tables.workflow_status.c.status
                    == WorkflowStatusString.ENQUEUED.value
                )
                .where(self._in_flight_status_prover())
                .where(version_predicate)
                .where(
                    self._name_filter(
                        self.tables.workflow_status.c.application_name, self.app_name
                    )
                )
                # Without a global budget, use skip_locked to only select rows that can be
                # locked. With one, use no_wait so all processes see a consistent table.
                .with_for_update(skip_locked=skip_locks, nowait=(not skip_locks))
            )
            for gate in self._claim_gate(queue.name, queue_partition_key):
                query = query.where(gate)
            if queue_partition_key is not None:
                query = query.where(
                    self.tables.workflow_status.c.queue_partition_key
                    == queue_partition_key
                )
            query = query.order_by(
                self.tables.workflow_status.c.priority.asc(),
                self.tables.workflow_status.c.created_at.asc(),
            )
            if max_tasks != sys.maxsize:
                query = query.limit(int(max_tasks))

            rows = c.execute(query).fetchall()
            DebugTriggers.debug_trigger_point(
                DebugTriggers.DEBUG_TRIGGER_FIND_AND_MARK_AFTER_SELECT
            )

            # Get the workflow IDs
            dequeued_ids: List[str] = [row[0] for row in rows]
            if len(dequeued_ids) > 0:
                dbos_logger.debug(
                    f"[{queue.name}] dequeueing {len(dequeued_ids)} task(s)"
                )
            claimed: Set[str] = set()
            # Chunk dequeues to stay under bind-parameter limits (SQLite caps at 32766, libpq at 65535).
            chunk_size = 4096
            for start in range(0, len(dequeued_ids), chunk_size):
                # Read per claim: a timeout must not count time spent waiting to claim.
                start_time_ms = int(time.time() * 1000)
                # Start the workflows by marking them PENDING and updating their executor ID.
                # RETURNING reports exactly the rows this statement flipped (requires SQLite >= 3.35).
                flipped_rows = c.execute(
                    self.tables.workflow_status.update()
                    .where(
                        *self._wf_in(
                            self.tables.workflow_status,
                            dequeued_ids[start : start + chunk_size],
                        )
                    )
                    .where(
                        self.tables.workflow_status.c.status
                        == WorkflowStatusString.ENQUEUED.value
                    )
                    # Re-check ownership alongside status, as the partitioned claim_guard does.
                    .where(
                        self._name_filter(
                            self.tables.workflow_status.c.application_name,
                            self.app_name,
                        )
                    )
                    .values(
                        status=WorkflowStatusString.PENDING.value,
                        owner_xid=owner_xid,
                        application_version=app_version,
                        executor_id=executor_id,
                        # Claim it, so the unclaimed partition drains as workflows run.
                        application_name=self.app_name,
                        started_at_epoch_ms=self._now_ms_sql(),
                        rate_limited=queue._limiter is not None
                        or queue._partition_limiter is not None,
                        # Count this dispatch against the DLQ limit; no later insert does it.
                        recovery_attempts=self.tables.workflow_status.c.recovery_attempts
                        + 1,
                        updated_at=self._now_ms_sql(),
                        # If a timeout is set, set the deadline on dequeue
                        workflow_deadline_epoch_ms=sa.case(
                            (
                                sa.and_(
                                    self.tables.workflow_status.c.workflow_timeout_ms.isnot(
                                        None
                                    ),
                                    self.tables.workflow_status.c.workflow_deadline_epoch_ms.is_(
                                        None
                                    ),
                                ),
                                sa.case(
                                    (
                                        self.tables.workflow_status.c.workflow_timeout_ms
                                        > _MAX_BIGINT - start_time_ms,
                                        _MAX_BIGINT,
                                    ),
                                    else_=start_time_ms
                                    + self.tables.workflow_status.c.workflow_timeout_ms,
                                ),
                            ),
                            else_=self.tables.workflow_status.c.workflow_deadline_epoch_ms,
                        ),
                    )
                    .returning(self.tables.workflow_status.c.workflow_uuid)
                ).fetchall()
                claimed.update(row[0] for row in flipped_rows)

            # Return the IDs of all functions we started, in dequeue order: RETURNING order is unspecified.
            return [id for id in dequeued_ids if id in claimed], None

    # Max heads dequeued per partitioned sweep: bounds dispatch, not the partition walk; leftover partitions rotate in on later polls via the PENDING gate.
    PARTITIONED_DEQUEUE_SWEEP_CAP = 8192

    # Max partitions a sweep claims per transaction, which bounds the locks it holds at once and for how long.
    PARTITIONED_DEQUEUE_BATCH_SIZE = 64

    def start_queued_partitioned_workflows(
        self,
        queue: "Queue",
        executor_id: str,
        app_version: str,
        max_tasks: int = sys.maxsize,
        *,
        owner_xid: Optional[str] = None,
        is_latest_version: Optional[bool] = None,
    ) -> List[str]:
        """Batch dequeue from a partitioned queue, optimized for the specific
        case where partition_concurrency=1. All other cases iterate and dequeue
        from each active partition successively.
        """
        assert queue._has_partition_limits()
        assert queue._partition_concurrency == 1
        assert queue._concurrency is None
        assert queue._limiter is None
        assert queue._partition_limiter is None
        ws = self.tables.workflow_status
        # CockroachDB runs under its own dialect and takes the Postgres path.
        is_postgres = self.engine.dialect.name != "sqlite"
        # A sharded database keeps the version row under another key, which the claim's transaction cannot span.
        if is_latest_version is None and self.sharded:
            is_latest_version = self._is_latest_version(app_version)
        # Sweeps whose heads differ lock disjoint rows, so a claim also takes its partition's lock; CockroachDB, without advisory locks, relies on its SERIALIZABLE default.
        use_partition_locks = self._uses_claim_locks()
        with self.engine.connect() as c:
            if is_latest_version is None:
                with c.begin():
                    is_latest_version = self._is_latest_version(app_version, c)
            version_predicate = ws.c.application_version == app_version
            if is_latest_version:
                version_predicate = sa.or_(
                    ws.c.application_version == app_version,
                    ws.c.application_version.is_(None),
                )
            status_prover = self._in_flight_status_prover()
            enq = sa.and_(
                *self._scoped(ws),
                ws.c.queue_name == queue.name,
                ws.c.status == WorkflowStatusString.ENQUEUED.value,
                status_prover,
                self._name_filter(ws.c.application_name, self.app_name),
            )

            def no_pending(pk: sa.ColumnElement[Any]) -> sa.ColumnElement[bool]:
                # No application filter by design: a mutual-exclusion probe must block on any owner's row.
                probe = (
                    sa.select(sa.literal(1))
                    .where(*self._scoped(ws))
                    .where(ws.c.queue_name == queue.name)
                    .where(ws.c.status == WorkflowStatusString.PENDING.value)
                    .where(status_prover)
                    .where(ws.c.queue_partition_key.isnot(None))
                    .where(ws.c.queue_partition_key == pk)
                )
                if is_postgres:
                    # OFFSET 0 keeps this one index probe per partition: pulled up into an anti join, Postgres may hash every PENDING row of the queue instead.
                    probe = probe.offset(sa.literal_column("0"))
                return ~probe.exists()

            def heads(
                keys: sa.FromClause,
                pk: sa.ColumnElement[Any],
                *where: sa.ColumnElement[bool],
            ) -> "sa.Select[Any]":
                """The (head, partition key) of each partition in keys that has a head, by key."""
                # A partition's head is its first version-eligible row; workflow_uuid totalizes the order (same head for every worker under created_at ties), and the index's trailing workflow_uuid makes this a pure top-1 probe.
                head_query = (
                    sa.select(ws.c.workflow_uuid)
                    .where(enq)
                    .where(ws.c.queue_partition_key == pk)
                    .where(version_predicate)
                    .order_by(
                        ws.c.priority.asc(),
                        ws.c.created_at.asc(),
                        ws.c.workflow_uuid.asc(),
                    )
                    .limit(1)
                )
                if is_postgres:
                    # LATERAL joins plan as tight nested loops; correlated scalar subqueries run as slower per-row SubPlans on Postgres.
                    head = head_query.lateral("head")
                    return (
                        sa.select(head.c.workflow_uuid, pk)
                        .select_from(keys.join(head, sa.true()))
                        .where(*where)
                        .order_by(pk.asc())
                    )
                # SQLite has no LATERAL; a correlated scalar subquery probes each head, with version-ineligible (NULL-head) partitions filtered in the outer select.
                probed = (
                    sa.select(
                        head_query.scalar_subquery().label("workflow_uuid"),
                        pk.label("pk"),
                    )
                    .select_from(keys)
                    .where(*where)
                    .subquery("heads")
                )
                return (
                    sa.select(probed.c.workflow_uuid, probed.c.pk)
                    .where(probed.c.workflow_uuid.isnot(None))
                    .order_by(probed.c.pk.asc())
                )

            # Walk distinct partition keys with a recursive-CTE loose index scan (one seek per key, mirroring get_queue_partitions) so sweep cost scales with partition count, not backlog depth.
            partitions = (
                sa.select(sa.func.min(ws.c.queue_partition_key).label("pk"))
                .where(enq)
                .where(ws.c.queue_partition_key.isnot(None))
                .cte("partitions", recursive=True)
            )
            next_pk = (
                sa.select(sa.func.min(ws.c.queue_partition_key))
                .where(enq)
                .where(ws.c.queue_partition_key > partitions.c.pk)
                .scalar_subquery()
            )
            partitions = partitions.union_all(
                sa.select(next_pk).where(partitions.c.pk.isnot(None))
            )
            # This worker's own budget bounds the sweep alongside the cap.
            sweep_limit = min(self.PARTITIONED_DEQUEUE_SWEEP_CAP, max_tasks)
            # When local concurrency is constrained, probe partitions in random order to prevent starvation
            sweep_order = (
                partitions.c.pk.asc()
                if max_tasks >= self.PARTITIONED_DEQUEUE_SWEEP_CAP
                else sa.func.random()
            )
            chosen = (
                sa.select(partitions.c.pk)
                .where(partitions.c.pk.isnot(None))
                .where(no_pending(partitions.c.pk))
                .order_by(sweep_order)
                .limit(sweep_limit)
                .subquery("chosen")
            )
            # The walk takes no lock: each batch below picks its heads again under its partitions' locks.
            with c.begin():
                partition_keys: List[str] = [
                    row[1] for row in c.execute(heads(chosen, chosen.c.pk)).fetchall()
                ]

            # Re-check queue/partition/version alongside status so a row resume_workflows moved to another queue mid-sweep is dropped, not hijacked.
            claim_guard = sa.and_(
                ws.c.status == WorkflowStatusString.ENQUEUED.value,
                ws.c.queue_name == queue.name,
                ws.c.queue_partition_key.isnot(None),
                version_predicate,
                self._name_filter(ws.c.application_name, self.app_name),
            )

            def claim_batch(batch: List[str]) -> List[str]:
                """Claim the heads of these partitions inside the open transaction, returning the IDs it marked PENDING."""
                held = batch
                if not is_postgres:
                    # pysqlite would run the head and no-pending reads in autocommit, letting workers co-admit a partition.
                    driver_conn = c.connection.driver_connection
                    if driver_conn is not None and not driver_conn.in_transaction:
                        c.execute(sa.text("BEGIN IMMEDIATE"))
                if use_partition_locks:
                    DebugTriggers.debug_trigger_point(
                        DebugTriggers.DEBUG_TRIGGER_PARTITIONED_DEQUEUE_BEFORE_LOCKS
                    )
                    # Partitions another sweep holds are left to it, or to the next poll.
                    held = self._partition_locks(c, queue.name, batch)
                    if not held:
                        return []

                # Pick the heads again under the locks, so a previous holder's claims and any newly visible head are seen.
                keys: sa.TableValuedAlias
                if is_postgres:
                    keys = (
                        sa.func.unnest(sa.literal(held, sa.ARRAY(sa.Text)))
                        .table_valued("pk")
                        .render_derived(name="batch")
                    )
                    pk = keys.c.pk
                else:
                    keys = sa.func.json_each(json.dumps(held)).table_valued(
                        "value", name="batch"
                    )
                    pk = keys.c.value
                candidate_ids: List[str] = [
                    row[0]
                    for row in c.execute(heads(keys, pk, no_pending(pk))).fetchall()
                ]
                if not candidate_ids:
                    return []
                DebugTriggers.debug_trigger_point(
                    DebugTriggers.DEBUG_TRIGGER_PARTITIONED_DEQUEUE_AFTER_CANDIDATES
                )

                # Lock the fixed candidate set -- never a LIMIT query, whose SKIP LOCKED could slide past a locked head and admit out of order. On SQLite this is a re-read under the write lock.
                locked_rows = c.execute(
                    sa.select(ws.c.workflow_uuid)
                    .where(*self._wf_in(ws, candidate_ids))
                    .where(claim_guard)
                    .with_for_update(skip_locked=True)
                ).fetchall()
                locked_ids = {row[0] for row in locked_rows}
                claim_ids = [id for id in candidate_ids if id in locked_ids]
                if not claim_ids:
                    return []

                # Read per claim: a timeout must not count time spent waiting to claim.
                start_time_ms = int(time.time() * 1000)
                # Start the workflows by marking them PENDING; RETURNING reports exactly the rows this statement flipped (requires SQLite >= 3.35).
                flipped_rows = c.execute(
                    ws.update()
                    .where(*self._wf_in(ws, claim_ids))
                    .where(claim_guard)
                    .values(
                        status=WorkflowStatusString.PENDING.value,
                        owner_xid=owner_xid,
                        application_version=app_version,
                        executor_id=executor_id,
                        # Claim the row, as the unpartitioned dequeue does.
                        application_name=self.app_name,
                        started_at_epoch_ms=self._now_ms_sql(),
                        rate_limited=False,
                        # Count this dispatch against the DLQ limit; no later insert does it.
                        recovery_attempts=ws.c.recovery_attempts + 1,
                        updated_at=self._now_ms_sql(),
                        # If a timeout is set, set the deadline on dequeue
                        workflow_deadline_epoch_ms=sa.case(
                            (
                                sa.and_(
                                    ws.c.workflow_timeout_ms.isnot(None),
                                    ws.c.workflow_deadline_epoch_ms.is_(None),
                                ),
                                sa.case(
                                    (
                                        ws.c.workflow_timeout_ms
                                        > _MAX_BIGINT - start_time_ms,
                                        _MAX_BIGINT,
                                    ),
                                    else_=start_time_ms + ws.c.workflow_timeout_ms,
                                ),
                            ),
                            else_=ws.c.workflow_deadline_epoch_ms,
                        ),
                    )
                    .returning(ws.c.workflow_uuid)
                ).fetchall()
                flipped_ids = {row[0] for row in flipped_rows}
                # Preserve partition order for submission.
                return [id for id in claim_ids if id in flipped_ids]

            # One short transaction per batch, so a sweep holds at most a batch's locks, and only while it claims that batch.
            ret_ids: List[str] = []
            batch_size = self.PARTITIONED_DEQUEUE_BATCH_SIZE
            for start in range(0, len(partition_keys), batch_size):
                try:
                    with c.begin():
                        batch_ids = claim_batch(
                            partition_keys[start : start + batch_size]
                        )
                except Exception as e:
                    # Earlier batches committed their claims, which must still reach dispatch; the next poll retries the rest.
                    if not ret_ids:
                        raise
                    dbos_logger.warning(
                        f"[{queue.name}] stopping a partitioned sweep after {len(ret_ids)} claim(s): {e}"
                    )
                    # The failed batch may have committed with its reply lost.
                    if owner_xid is not None:
                        ret_ids += [
                            id
                            for id in self.get_claimed_workflows(queue.name, owner_xid)
                            if id not in ret_ids
                        ]
                    break
                ret_ids.extend(batch_ids)
            if ret_ids:
                dbos_logger.debug(f"[{queue.name}] dequeueing {len(ret_ids)} task(s)")
            return ret_ids

    @db_retry()
    def reenqueue_for_recovery(
        self, workflow_id: str, executor_ids: List[str], recovery_queue_name: str
    ) -> bool:
        """Return a PENDING workflow to a queue so it is re-dispatched. Returns
        whether the row was re-enqueued.

        The executor_ids predicate makes recovery idempotent. Recovery declares a
        set of executors dead; once any live executor dequeues the workflow,
        start_queued_workflows sets the workflow's executor ID on the row, so a
        duplicate recovery request for the original (dead) executor matches
        nothing instead of re-enqueueing a running workflow.
        """
        if not executor_ids:
            return False
        with self.engine.begin() as c:
            res = c.execute(
                self._reenqueue_for_recovery(executor_ids, recovery_queue_name).where(
                    *self._wf(self.tables.workflow_status, workflow_id)
                )
            )
            return res.rowcount > 0

    @db_retry()
    def reenqueue_batch_for_recovery(
        self,
        workflow_ids: List[str],
        executor_ids: List[str],
        recovery_queue_name: str,
    ) -> Set[str]:
        """reenqueue_for_recovery for many workflows in one statement. Returns the
        IDs of those re-enqueued."""
        if not workflow_ids or not executor_ids:
            return set()
        ws = self.tables.workflow_status
        with self.engine.begin() as c:
            rows = c.execute(
                self._reenqueue_for_recovery(executor_ids, recovery_queue_name)
                .where(*self._wf_in(ws, workflow_ids))
                .returning(ws.c.workflow_uuid)
            ).fetchall()
            return {row[0] for row in rows}

    def _reenqueue_for_recovery(
        self, executor_ids: List[str], recovery_queue_name: str
    ) -> sa.Update:
        """The update returning these executors' PENDING workflows to a queue; the
        caller names the workflows."""
        ws = self.tables.workflow_status
        return (
            sa.update(ws)
            .where(ws.c.status == WorkflowStatusString.PENDING.value)
            .where(ws.c.executor_id.in_(executor_ids))
            .values(
                status=WorkflowStatusString.ENQUEUED.value,
                owner_xid=None,
                started_at_epoch_ms=None,
                updated_at=self._now_ms_sql(),
                queue_name=sa.func.coalesce(ws.c.queue_name, recovery_queue_name),
            )
        )

    T = TypeVar("T")

    def call_function_as_step(
        self, fn: Callable[[], T], function_name: str, ctx: Optional[DBOSContext]
    ) -> T:
        start_time = int(time.time() * 1000)
        if not (ctx and ctx.is_workflow()):
            return fn()
        res = self.check_operation_execution(
            ctx.workflow_id, ctx.function_id, function_name
        )
        if res is not None:
            return cast(SystemDatabase.T, self._replay_recorded(res, function_name))
        try:
            # In the step's context, so DBOS calls the operation makes belong to the step.
            with EnterDBOSStepCtx({"name": function_name}, ctx, traced=False):
                result = fn()
        except Exception as e:
            # Recorded so a replay re-raises it rather than re-running the operation; an operation
            # that should survive transient database errors must retry them itself.
            self._record_operation_error(
                ctx.workflow_id, ctx.function_id, function_name, start_time, e
            )
            raise
        serval, serialization = serialize_value(result, None, self.serializer)
        self.record_operation_result(
            {
                "workflow_uuid": ctx.workflow_id,
                "function_id": ctx.function_id,
                "function_name": function_name,
                "started_at_epoch_ms": start_time,
                "output": serval,
                "serialization": serialization,
                "error": None,
                "child_workflow_id": None,
            }
        )
        return result

    async def call_coroutine_as_step(
        self,
        fn: Callable[[], Awaitable[T]],
        function_name: str,
        ctx: Optional[DBOSContext],
    ) -> T:
        start_time = int(time.time() * 1000)
        if not (ctx and ctx.is_workflow()):
            return await fn()
        res = await asyncio.to_thread(
            self.check_operation_execution,
            ctx.workflow_id,
            ctx.function_id,
            function_name,
        )
        if res is not None:
            return cast(SystemDatabase.T, self._replay_recorded(res, function_name))
        try:
            # In the step's context, so DBOS calls the operation makes belong to the step.
            with EnterDBOSStepCtx({"name": function_name}, ctx, traced=False):
                result = await fn()
        except Exception as e:
            # Recorded so a replay re-raises it rather than re-running the operation; an operation
            # that should survive transient database errors must retry them itself.
            await asyncio.to_thread(
                self._record_operation_error,
                ctx.workflow_id,
                ctx.function_id,
                function_name,
                start_time,
                e,
            )
            raise
        serval, serialization = serialize_value(result, None, self.serializer)
        await asyncio.to_thread(
            self.record_operation_result,
            {
                "workflow_uuid": ctx.workflow_id,
                "function_id": ctx.function_id,
                "function_name": function_name,
                "started_at_epoch_ms": start_time,
                "output": serval,
                "serialization": serialization,
                "error": None,
                "child_workflow_id": None,
            },
        )
        return result

    @db_retry()
    def init_workflow(
        self,
        status: WorkflowStatusInternal,
        *,
        creator_xid: Optional[str],
        reuse_policy: Optional[WorkflowIDReusePolicy] = None,
    ) -> tuple[WorkflowStatuses, bool]:
        """
        Record the initial status and inputs for a workflow, and indicate if this is a new record
        """
        with self.engine.begin() as conn:
            wf_status, should_execute = self._insert_workflow_status(
                status,
                conn,
                creator_xid=creator_xid,
                reuse_policy=reuse_policy,
            )
        DebugTriggers.debug_trigger_point(DebugTriggers.DEBUG_TRIGGER_INITWF_COMMIT)
        return wf_status, should_execute

    @db_retry()
    def init_child_workflow(
        self,
        status: WorkflowStatusInternal,
        *,
        creator_xid: str,
        parent_workflow_id: str,
        parent_function_id: int,
        function_name: str,
        started_at_epoch_ms: int,
        reuse_policy: Optional[WorkflowIDReusePolicy] = None,
        parent_owner_xid: Optional[str] = None,
    ) -> tuple[WorkflowStatuses, bool]:
        """Insert a child's status row and record it as the parent's step in one transaction, so a crash leaves both or neither.

        parent_owner_xid defaults to the ambient context's token; the inline child path passes
        the parent's, since it runs inside the child's context."""
        child_workflow_id = status["workflow_uuid"]
        if parent_owner_xid is None:
            parent_owner_xid = current_owner_xid(parent_workflow_id)
        with self.engine.begin() as conn:
            if parent_owner_xid is not None:
                self._check_owner_txn(conn, parent_workflow_id, parent_owner_xid)
            result = self._insert_workflow_status(
                status,
                conn,
                creator_xid=creator_xid,
                reuse_policy=reuse_policy,
            )
            inserted = conn.execute(
                self.dialect.insert(self.tables.operation_outputs)
                .values(
                    **self._wf_values(parent_workflow_id),
                    workflow_uuid=parent_workflow_id,
                    function_id=parent_function_id,
                    function_name=function_name,
                    child_workflow_id=child_workflow_id,
                    # Spans the launch only: the parent does not wait for the child here.
                    started_at_epoch_ms=started_at_epoch_ms,
                    completed_at_epoch_ms=int(time.time() * 1000),
                    retention_timestamp=self._now_ms_sql(),
                    application_name=self.app_name,
                )
                .on_conflict_do_nothing()
                .returning(self.tables.operation_outputs.c.function_id)
            ).fetchone()
            if inserted is None:
                existing = conn.execute(
                    sa.select(self.tables.operation_outputs.c.child_workflow_id).where(
                        *self._wf(self.tables.operation_outputs, parent_workflow_id),
                        self.tables.operation_outputs.c.function_id
                        == parent_function_id,
                    )
                ).fetchone()
                # Same child means an idempotent db_retry; a different child means nondeterminism.
                if existing is None or existing[0] != child_workflow_id:
                    raise DBOSStepNondeterminismError(
                        parent_workflow_id, parent_function_id
                    )
        DebugTriggers.debug_trigger_point(DebugTriggers.DEBUG_TRIGGER_INITWF_COMMIT)
        return result

    def _max_partition_key_created_at(
        self, keys: List[Tuple[Optional[str], str]]
    ) -> Dict[Tuple[Optional[str], str], int]:
        """Highest created_at among still-active (ENQUEUED/PENDING) rows per (queue, partition key), to seed the in-memory cursor so per-key order survives a restart/rebalance."""
        if not keys:
            return {}
        queue_names = {queue_name for queue_name, _ in keys}
        partition_keys = {partition_key for _, partition_key in keys}
        # One arm per status so idx_workflow_status_partition_dequeue_v3 can seek: a status IN (...) matching that index's own predicate is dropped as redundant, leaving its status column unbound and blocking the seek on queue_partition_key.
        arms = [
            sa.select(
                self.tables.workflow_status.c.queue_name,
                self.tables.workflow_status.c.queue_partition_key,
                sa.func.max(self.tables.workflow_status.c.created_at),
            )
            .where(*self._scoped(self.tables.workflow_status))
            .where(self.tables.workflow_status.c.queue_name.in_(queue_names))
            .where(
                self.tables.workflow_status.c.queue_partition_key.in_(partition_keys)
            )
            .where(self.tables.workflow_status.c.status == status)
            .group_by(
                self.tables.workflow_status.c.queue_name,
                self.tables.workflow_status.c.queue_partition_key,
            )
            for status in (
                WorkflowStatusString.ENQUEUED.value,
                WorkflowStatusString.PENDING.value,
            )
        ]
        with self.engine.begin() as c:
            rows = c.execute(sa.union_all(*arms)).fetchall()
        # The IN lists cross-product, so discard groups for pairs this batch never asked about.
        requested = set(keys)
        seeds: Dict[Tuple[Optional[str], str], int] = {}
        for queue_name, partition_key, max_created_at in rows:
            key = (queue_name, partition_key)
            if max_created_at is None or key not in requested:
                continue
            # Fold the per-status arms back into one high-water mark per key.
            seeds[key] = max(seeds.get(key, 0), max_created_at)
        return seeds

    def init_workflows(self, statuses: List[WorkflowStatusInternal]) -> Set[str]:
        """
        Batch-insert ENQUEUED workflow status rows in a single transaction.

        Rows whose workflow_uuid already exists are skipped rather than updated,
        making this idempotent under redelivery (e.g. Kafka). Returns the IDs of
        the rows actually inserted.
        """
        if len(statuses) == 0:
            return set()
        rows, input_rows = self._batch_workflow_rows(statuses)
        with self.engine.begin() as conn:
            return self._insert_workflow_batch(conn, rows, input_rows)

    @db_retry()
    def enqueue_scheduled_workflows(
        self, statuses: List[WorkflowStatusInternal], fired_at: Dict[str, str]
    ) -> Set[str]:
        """Batch-enqueue scheduled runs, skipping existing IDs, and stamp last_fired_at from
        fired_at (workflow ID -> tick) for the runs inserted, in one transaction."""
        if len(statuses) == 0:
            return set()
        rows, input_rows = self._batch_workflow_rows(statuses)
        with self.engine.begin() as conn:
            inserted = self._insert_workflow_batch(conn, rows, input_rows)
            self._stamp_last_fired_at(conn, statuses, fired_at, inserted)
        return inserted

    def _stamp_last_fired_at(
        self,
        conn: sa.Connection,
        statuses: List[WorkflowStatusInternal],
        fired_at: Dict[str, str],
        inserted: Set[str],
    ) -> None:
        """Set each schedule's last_fired_at to its last inserted tick, statuses being in tick order."""
        latest: Dict[str, str] = {}
        for status in statuses:
            workflow_id = status["workflow_uuid"]
            schedule_name = status["schedule_name"]
            if (
                workflow_id in inserted
                and workflow_id in fired_at
                and schedule_name is not None
            ):
                latest[schedule_name] = fired_at[workflow_id]
        if not latest:
            return
        ws = self.tables.workflow_schedules
        conn.execute(
            sa.update(ws)
            .where(*self._global(ws), ws.c.schedule_name == sa.bindparam("b_name"))
            .values(last_fired_at=sa.bindparam("b_fired")),
            # Sorted, like apply_schedules, so concurrent writers lock schedule rows in one order.
            [{"b_name": name, "b_fired": latest[name]} for name in sorted(latest)],
        )

    def _batch_workflow_rows(
        self, statuses: List[WorkflowStatusInternal]
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """The status and input rows a batch insert writes for these ENQUEUED workflows."""
        # Stamp created_at monotonic within each partition key so per-key order holds across batches; unordered rows (no key) get the database's statement time, as a single insert does.
        now_ms = int(time.time() * 1000)
        db_now_ms = self._statement_ms_sql()
        # On first sight of a key, seed its cursor from the DB high-water mark so per-key order survives a restart/rebalance instead of resetting to wall-clock.
        # Cursors are scoped per (queue, partition key), matching how the dequeue query orders rows.
        batch_keys = {
            (s["queue_name"], s["queue_partition_key"])
            for s in statuses
            if s["queue_partition_key"] is not None
        }
        with self._batch_created_at_lock:
            unseen_keys = [
                k for k in batch_keys if k not in self._batch_created_at_cursors
            ]
        seeds = self._max_partition_key_created_at(unseen_keys)
        created_ats: List[Any] = []
        with self._batch_created_at_lock:
            for seeded_key, seeded_max in seeds.items():
                # Advance past the DB high-water mark; max() guards a concurrent batch that already advanced this key.
                self._batch_created_at_cursors[seeded_key] = max(
                    self._batch_created_at_cursors.get(seeded_key, 0), seeded_max + 1
                )
            next_for_key: Dict[Tuple[Optional[str], str], int] = {}
            for status in statuses:
                partition_key = status["queue_partition_key"]
                if partition_key is None:
                    created_ats.append(db_now_ms)
                    continue
                key = (status["queue_name"], partition_key)
                value = next_for_key.get(key)
                if value is None:
                    value = max(now_ms, self._batch_created_at_cursors.get(key, 0))
                created_ats.append(value)
                next_for_key[key] = value + 1
            self._batch_created_at_cursors.update(next_for_key)
        rows: List[Dict[str, Any]] = []
        for i, status in enumerate(statuses):
            assert status["status"] == WorkflowStatusString.ENQUEUED.value
            assert status["deduplication_id"] is None
            rows.append(
                {
                    **self._wf_values(
                        status["workflow_uuid"], shard_key=status["shard_key"]
                    ),
                    "workflow_uuid": status["workflow_uuid"],
                    "status": status["status"],
                    "name": status["name"],
                    "class_name": status["class_name"],
                    "config_name": status["config_name"],
                    "executor_id": status["executor_id"],
                    "application_version": status["app_version"],
                    "application_id": status["app_id"],
                    "authenticated_user": status["authenticated_user"],
                    "authenticated_roles": status["authenticated_roles"],
                    "assumed_role": status["assumed_role"],
                    "queue_name": status["queue_name"],
                    "recovery_attempts": 0,
                    "workflow_timeout_ms": status["workflow_timeout_ms"],
                    "workflow_deadline_epoch_ms": status["workflow_deadline_epoch_ms"],
                    "deduplication_id": None,
                    "priority": status["priority"],
                    "serialization": status["serialization"],
                    "queue_partition_key": status["queue_partition_key"],
                    "parent_workflow_id": status["parent_workflow_id"],
                    **self._parent_values(status["parent_workflow_id"]),
                    "creator_xid": None,
                    "delay_until_epoch_ms": status["delay_until_epoch_ms"],
                    "attributes": status["attributes"],
                    "schedule_name": status["schedule_name"],
                    "application_name": status["application_name"],
                    "object_name": status["object_name"],
                    "object_id": status["object_id"],
                    "created_at": created_ats[i],
                    "updated_at": created_ats[i],
                }
            )
        input_rows: List[Dict[str, Any]] = [
            {
                **self._wf_values(
                    status["workflow_uuid"], shard_key=status["shard_key"]
                ),
                "workflow_uuid": status["workflow_uuid"],
                "inputs": status["inputs"],
                "retention_timestamp": created_ats[i],
            }
            for i, status in enumerate(statuses)
        ]
        return rows, input_rows

    def _insert_workflow_batch(
        self,
        conn: sa.Connection,
        rows: List[Dict[str, Any]],
        input_rows: List[Dict[str, Any]],
    ) -> Set[str]:
        """Insert a batch's rows, skipping existing IDs. Returns the IDs inserted."""
        # One global insert order, so batches overlapping across processes wait on each other instead of deadlocking.
        rows = sorted(rows, key=lambda row: row["workflow_uuid"])
        input_rows = sorted(input_rows, key=lambda row: row["workflow_uuid"])
        inserted: Set[str] = set()
        # Chunk to stay well under bind-parameter limits (~30 params per row).
        chunk_size = 500
        for start in range(0, len(rows), chunk_size):
            chunk = rows[start : start + chunk_size]
            result = self._insert_rows(
                conn,
                lambda batch: self.dialect.insert(self.tables.workflow_status)
                .values(batch)
                .on_conflict_do_nothing(
                    index_elements=self._key_conflict("workflow_uuid")
                )
                .returning(self.tables.workflow_status.c.workflow_uuid),
                chunk,
                returning=True,
            )
            inserted.update(row[0] for row in result)
        for start in range(0, len(input_rows), chunk_size):
            self._insert_rows(
                conn,
                lambda batch: self.dialect.insert(self.tables.workflow_input)
                .values(batch)
                .on_conflict_do_nothing(
                    index_elements=self._key_conflict("workflow_uuid")
                ),
                input_rows[start : start + chunk_size],
            )
        return inserted

    def _apply_caller_schema(self, conn: Union[sa.Connection, Session]) -> None:
        """Translate the placeholder schema on a caller-owned Connection/Session (the caller's own statements are unaffected)."""
        # Set the option in place on the underlying Connection. Session.connection(execution_options=...)
        # is silently ignored once the caller has already procured the connection (run any statement) in
        # this transaction, which is the normal case for a caller-owned transaction.
        if isinstance(conn, Session):
            conn = conn.connection()
        existing = conn.get_execution_options().get("schema_translate_map") or {}
        conn.execution_options(
            schema_translate_map={**existing, SCHEMA_PLACEHOLDER: self.schema}
        )

    def init_workflow_with_connection(
        self,
        status: WorkflowStatusInternal,
        conn: Union[sa.Connection, Session],
        *,
        creator_xid: Optional[str] = None,
        reuse_policy: Optional[WorkflowIDReusePolicy] = None,
    ) -> tuple[WorkflowStatuses, bool]:
        """
        Record the initial status and inputs for a workflow using a caller-owned
        SQLAlchemy Connection or ORM Session.

        Does not begin, commit, rollback, or retry. The caller owns the
        transaction. The connection or session must target the DBOS system
        database; it cannot atomically span a separate database.
        """
        self._apply_caller_schema(conn)
        return self._insert_workflow_status(
            status,
            conn,
            creator_xid=creator_xid,
            reuse_policy=reuse_policy,
        )

    def check_connection(self) -> None:
        try:
            with self.engine.begin() as conn:
                conn.execute(sa.text("SELECT 1")).fetchall()
        except Exception as e:
            dbos_logger.error(f"Error connecting to the DBOS system database: {e}")
            raise

    @contextmanager
    def _single_statement_connection(self) -> Generator[sa.Connection, None, None]:
        """A connection for one statement, which is atomic alone: autocommit saves the BEGIN
        and COMMIT round trips. SQLite keeps its transaction."""
        if self._is_sqlite:
            with self.engine.begin() as c:
                yield c
            return
        with self.engine.connect() as c:
            c.execution_options(isolation_level="AUTOCOMMIT")
            yield c

    def _stream_insert(self, key_columns: Sequence[str]) -> sa.Insert:
        """An INSERT ... SELECT of a stream value at the next offset, with named bind parameters."""
        st = self.tables.streams
        # One object per name, so each parameter appears once in the statement's binds.
        key_params = {
            c: sa.bindparam(f"key_{c}", type_=st.c[c].type) for c in key_columns
        }
        wf_id = sa.bindparam("wf_id", type_=st.c.workflow_uuid.type)
        stream_key = sa.bindparam("key", type_=st.c.key.type)
        next_offset = (
            sa.func.coalesce(
                sa.select(sa.func.max(st.c.offset))
                .where(
                    *[st.c[c] == p for c, p in key_params.items()],
                    st.c.workflow_uuid == wf_id,
                    st.c.key == stream_key,
                )
                .correlate(None)
                .scalar_subquery(),
                -1,
            )
            + 1
        )
        return sa.insert(st).from_select(
            [*key_columns, "workflow_uuid", "function_id", "key", "value"]
            + ["serialization", "offset"],
            sa.select(
                *[p.label(c) for c, p in key_params.items()],
                wf_id.label("workflow_uuid"),
                sa.bindparam("function_id", type_=st.c.function_id.type).label(
                    "function_id"
                ),
                stream_key.label("key"),
                sa.bindparam("value", type_=st.c.value.type).label("value"),
                sa.bindparam("serialization", type_=st.c.serialization.type).label(
                    "serialization"
                ),
                next_offset.label("offset"),
            ),
        )

    def _stream_write(self, key_columns: Sequence[str], record_step: bool) -> Any:
        """The stream insert, then a lock on the workflow row returning its owner, then with record_step
        the step's row if the owner matches. Each CTE runs after the one it tests, so the insert precedes the lock.
        """
        ws, oo = self.tables.workflow_status, self.tables.operation_outputs
        one: sa.ColumnClause[Any] = sa.literal_column("1")
        keys = {c: sa.bindparam(f"key_{c}", type_=ws.c[c].type) for c in key_columns}
        wf_id = sa.bindparam("wf_id", type_=ws.c.workflow_uuid.type)
        inserted = self._stream_insert(key_columns).returning(one).cte("inserted")
        # FOR NO KEY UPDATE, held to commit so a hand-off cannot land before the write does.
        locked = (
            sa.select(ws.c.owner_xid)
            .where(
                *[ws.c[c] == p for c, p in keys.items()],
                ws.c.workflow_uuid == wf_id,
                sa.exists(sa.select(one).select_from(inserted)),
            )
            .with_for_update(key_share=True)
            .cte("locked")
        )
        columns: List[Any] = [
            sa.select(locked.c.owner_xid).scalar_subquery().label("owner_xid")
        ]
        if record_step:
            insert = self.dialect.insert(oo)
            owner = sa.bindparam("owner", type_=ws.c.owner_xid.type)
            stepped = (
                insert.from_select(
                    [*key_columns, "workflow_uuid", "function_id", "function_name"]
                    + ["started_at_epoch_ms", "completed_at_epoch_ms"]
                    + ["application_name", "retention_timestamp"],
                    sa.select(
                        *[p.label(c) for c, p in keys.items()],
                        wf_id.label("workflow_uuid"),
                        sa.bindparam("function_id", type_=oo.c.function_id.type).label(
                            "function_id"
                        ),
                        sa.bindparam(
                            "function_name", type_=oo.c.function_name.type
                        ).label("function_name"),
                        sa.bindparam(
                            "started_at", type_=oo.c.started_at_epoch_ms.type
                        ).label("started_at_epoch_ms"),
                        sa.bindparam(
                            "completed_at", type_=oo.c.completed_at_epoch_ms.type
                        ).label("completed_at_epoch_ms"),
                        sa.bindparam(
                            "application_name", type_=oo.c.application_name.type
                        ).label("application_name"),
                        self._now_ms_sql().label("retention_timestamp"),
                    ).where(
                        sa.exists(
                            sa.select(one)
                            .select_from(locked)
                            .where(locked.c.owner_xid == owner)
                        )
                    ),
                )
                # As in _record_operation_result_txn: an existing row comes back for the caller to compare.
                .on_conflict_do_update(
                    index_elements=self._key_conflict("workflow_uuid", "function_id"),
                    set_={"completed_at_epoch_ms": oo.c.completed_at_epoch_ms},
                )
                .returning(oo.c.completed_at_epoch_ms)
                .cte("stepped")
            )
            columns.append(
                sa.select(stepped.c.completed_at_epoch_ms)
                .scalar_subquery()
                .label("completed_at")
            )
        return sa.select(*columns)

    def _write_stream_value_txn(
        self,
        conn: sa.Connection,
        workflow_uuid: str,
        function_id: int,
        key: str,
        serialized_value: Optional[str],
        serialization: Optional[str],
        owner_xid: Optional[str],
        step: Optional[OperationResultInternal] = None,
    ) -> None:
        """Insert a stream value at the next offset, check the writer still owns the workflow, and
        record step if given. With an owner on an unsharded Postgres-family database, one statement does all three.
        """
        keys = self._wf_values(workflow_uuid)
        values: Dict[str, Any] = {
            **{f"key_{column}": value for column, value in keys.items()},
            "wf_id": workflow_uuid,
            "function_id": function_id,
            "key": key,
            "value": serialized_value,
            "serialization": serialization,
        }
        completed_at = int(time.time() * 1000)
        # SQLite cannot put an INSERT in a WITH clause, routers get plain statements, and no owner means no lock.
        if self._is_sqlite or self.sharded or owner_xid is None:
            self._execute_prepared(
                conn,
                "insert_stream_value",
                values,
                lambda: self._stream_insert(list(keys)),
                insert_columns=False,
            )
            # After the insert, in the order the workflow-level writes lock, so they cannot deadlock.
            if step is not None:
                self._record_operation_result_txn(
                    step, completed_at, conn=conn, owner_xid=owner_xid
                )
            elif owner_xid is not None:
                self._check_owner_txn(conn, workflow_uuid, owner_xid)
            return
        if step is not None:
            values.update(
                owner=owner_xid,
                function_name=step["function_name"],
                started_at=step["started_at_epoch_ms"],
                completed_at=completed_at,
                application_name=self.app_name,
            )
        row = self._execute_prepared(
            conn,
            "write_stream" if step is None else "write_stream_and_step",
            values,
            lambda: self._stream_write(list(keys), record_step=step is not None),
            insert_columns=False,
        ).one()
        # Raised inside the transaction, so the stream row rolls back with it.
        if row[0] != owner_xid:
            raise DBOSWorkflowConflictIDError(workflow_uuid)
        if step is not None and (row[1] is None or int(row[1]) != completed_at):
            raise DBOSStepNondeterminismError(workflow_uuid, function_id)

    @db_retry()
    def write_stream_from_step(
        self,
        workflow_uuid: str,
        function_id: int,
        key: str,
        value: Any,
        *,
        serialization_type: WorkflowSerializationFormat,
    ) -> None:
        """
        Write a key-value pair to the stream at the first unused offset.
        """
        # Serialize the value before storing
        serialized_value, serialization = serialize_value(
            value,
            serialization_type,
            self.serializer,
        )

        owner_xid = current_owner_xid(workflow_uuid)

        while True:
            try:
                with self.engine.begin() as c:
                    self._write_stream_value_txn(
                        c,
                        workflow_uuid,
                        function_id,
                        key,
                        serialized_value,
                        serialization,
                        owner_xid,
                    )
                self._signal_notification(
                    _dbos_streams_channel, f"{workflow_uuid}::{key}"
                )
                return
            except sa.exc.IntegrityError as e:
                # Only an offset conflict resolves on retry; anything else would spin forever.
                if not self._is_unique_constraint_violation(e):
                    raise
                # The rival writer committed, so a retry sees its offset; a short random wait keeps losers from colliding again.
                dbos_logger.debug(
                    f"Stream offset conflict for workflow {workflow_uuid}, key {key}; retrying"
                )
                time.sleep(random.uniform(0, 0.005))
                continue

    @db_retry()
    def write_stream_from_workflow(
        self,
        workflow_uuid: str,
        function_id: int,
        key: str,
        value: Any,
        *,
        serialization_type: WorkflowSerializationFormat,
        function_name: str = "DBOS.writeStream",
    ) -> None:
        """
        Write a key-value pair to the stream at the first unused offset.
        """
        serialized_value, serialization = serialize_value(
            value,
            serialization_type,
            self.serializer,
        )

        start_time = int(time.time() * 1000)
        owner_xid = current_owner_xid(workflow_uuid)
        while True:
            try:
                with self.engine.begin() as c:
                    recorded_output = self._check_operation_execution_txn(
                        workflow_uuid, function_id, function_name, conn=c
                    )
                    if recorded_output is not None:
                        dbos_logger.debug(
                            f"Replaying writeStream, id: {function_id}, key: {key}"
                        )
                        self._raise_recorded_error(recorded_output)
                        return

                    output: OperationResultInternal = {
                        "workflow_uuid": workflow_uuid,
                        "function_id": function_id,
                        "function_name": function_name,
                        "started_at_epoch_ms": start_time,
                        "output": None,
                        "error": None,
                        "serialization": None,
                        "child_workflow_id": None,
                    }
                    self._write_stream_value_txn(
                        c,
                        workflow_uuid,
                        function_id,
                        key,
                        serialized_value,
                        serialization,
                        owner_xid,
                        step=output,
                    )
            # Caught outside the transaction, as pg8000 cannot commit one that failed.
            except sa.exc.IntegrityError as e:
                # Only an offset conflict is worth retrying; see write_stream_from_step.
                if not self._is_unique_constraint_violation(e):
                    raise
                dbos_logger.debug(
                    f"Stream offset conflict for workflow {workflow_uuid}, key {key}; retrying"
                )
                time.sleep(random.uniform(0, 0.005))
                continue
            self._signal_notification(_dbos_streams_channel, f"{workflow_uuid}::{key}")
            return

    def close_stream_from_workflow(
        self, workflow_uuid: str, function_id: int, key: str
    ) -> None:
        """Write a sentinel value to the stream at the first unused offset to mark it as closed."""
        self.write_stream_from_workflow(
            workflow_uuid,
            function_id,
            key,
            _dbos_stream_closed_sentinel,
            serialization_type=WorkflowSerializationFormat.PORTABLE,
            function_name="DBOS.closeStream",
        )

    def close_stream_from_step(
        self, workflow_uuid: str, function_id: int, key: str
    ) -> None:
        """Write a sentinel value to the stream at the first unused offset to mark it as closed."""
        self.write_stream_from_step(
            workflow_uuid,
            function_id,
            key,
            _dbos_stream_closed_sentinel,
            serialization_type=WorkflowSerializationFormat.PORTABLE,
        )

    def register_stream_listener(
        self, workflow_uuid: str, key: str
    ) -> Tuple[LoopAwareEvent, str]:
        """Register an event for the listener to signal when the stream is written.

        Returns the event to wait on and the payload key to unregister later.
        Must be called before reading so a notification arriving between a read
        and the wait is not lost.
        """
        payload, components = self._waiter(workflow_uuid, key)
        event = LoopAwareEvent()
        self.streams_map.add(payload, event, components)
        return event, payload

    def unregister_stream_listener(self, payload: str, event: LoopAwareEvent) -> None:
        """Drop a previously registered stream listener event."""
        self.streams_map.pop(payload, event)

    @db_retry()
    def read_stream_values(
        self,
        workflow_uuid: str,
        key: str,
        offset: int,
        limit: int,
        check_prior_close: bool = False,
    ) -> Tuple[Optional[str], List[Tuple[Optional[str], Optional[str]]]]:
        """Read up to limit consecutive serialized stream values from offset and the owning workflow's status in one round trip.

        Returns (status, values). status is None if the workflow does not exist; values holds the
        (serialized value, serialization) pairs at offset, offset + 1, ... up to the first offset
        with nothing written. When check_prior_close is set and the offset is past a closed stream,
        return its close marker instead of an empty batch so the reader knows not to wait. The reader
        deserializes each value when it delivers it. Both come from one statement, so they share a
        snapshot. A terminal status does not imply the stream is complete: cancel and timeout set
        it out-of-band while the workflow is still running, so a caller that stops reading must
        first drain to the first empty offset.
        """
        keys = self._wf_values(workflow_uuid)
        params: Dict[str, Any] = {
            **{f"key_{column}": value for column, value in keys.items()},
            "wf_id": workflow_uuid,
            "key": key,
            "start": offset,
            "end": offset + limit,
        }

        def build() -> Any:
            ws, st = self.tables.workflow_status, self.tables.streams
            # LEFT JOIN so a workflow with nothing at offset still reports its status. The offset range
            # keeps this a single range scan on the (workflow_uuid, key, offset) primary key.
            join = ws.outerjoin(
                st,
                sa.and_(
                    self._wf_join(st, ws),
                    st.c.key == sa.bindparam("key", type_=st.c.key.type),
                    st.c.offset >= sa.bindparam("start", type_=st.c.offset.type),
                    st.c.offset < sa.bindparam("end", type_=st.c.offset.type),
                ),
            )
            query = sa.select(ws.c.status, st.c.value, st.c.serialization, st.c.offset)
            if check_prior_close:
                # Only a reader starting mid-stream can have skipped the close marker.
                # On a miss, probe the tail by primary key in the same snapshot.
                prior = st.alias()
                closed = (
                    sa.select(
                        sa.and_(
                            prior.c.serialization == DBOSPortableJSON.name(),
                            prior.c.value == _serialized_stream_closed_sentinel,
                        )
                    )
                    .where(
                        *[
                            prior.c[c]
                            == sa.bindparam(f"key_{c}", type_=prior.c[c].type)
                            for c in keys
                        ],
                        prior.c.workflow_uuid
                        == sa.bindparam("wf_id", type_=prior.c.workflow_uuid.type),
                        prior.c.key == sa.bindparam("key", type_=st.c.key.type),
                        prior.c.offset < sa.bindparam("start", type_=st.c.offset.type),
                    )
                    .order_by(prior.c.offset.desc())
                    .limit(1)
                    .correlate(None)
                    .scalar_subquery()
                )
                query = query.add_columns(sa.case((st.c.offset.is_(None), closed)))
            return (
                query.select_from(join)
                .where(
                    *[
                        ws.c[c] == sa.bindparam(f"key_{c}", type_=ws.c[c].type)
                        for c in keys
                    ],
                    ws.c.workflow_uuid
                    == sa.bindparam("wf_id", type_=ws.c.workflow_uuid.type),
                )
                .order_by(st.c.offset)
            )

        # Polling read (listener-less clients poll the offset) under the limiter; inside db_retry so the permit frees across backoff.
        with self.poll_limiter, self._single_statement_connection() as c:
            rows = self._execute_prepared(
                c,
                (
                    "read_stream_values_at_offset"
                    if check_prior_close
                    else "read_stream_values"
                ),
                params,
                build,
                insert_columns=False,
            ).fetchall()

        if not rows:
            return None, []
        if check_prior_close and rows[0][4]:
            return rows[0][0], [
                (_serialized_stream_closed_sentinel, DBOSPortableJSON.name())
            ]
        values: List[Tuple[Optional[str], Optional[str]]] = []
        # streams.offset is non-nullable, so a NULL here means the join matched nothing from offset.
        for row in rows:
            if row[3] != offset + len(values):
                break
            values.append((row[1], row[2]))
        return rows[0][0], values

    @db_retry()
    def get_checkpoint_name(
        self, *, workflow_id: str, function_id: int
    ) -> Optional[str]:
        """Return the name of the checkpoint recorded at this point in history, if any."""
        with self.engine.begin() as c:
            checkpoint_name: str | None = c.execute(
                sa.select(self.tables.operation_outputs.c.function_name).where(
                    *self._wf(self.tables.operation_outputs, workflow_id),
                    self.tables.operation_outputs.c.function_id == function_id,
                )
            ).scalar()
            return checkpoint_name

    def _checkpoint_at_or_after_txn(
        self, c: sa.Connection, workflow_id: str, function_id: int
    ) -> Optional[Tuple[int, str]]:
        """The earliest checkpoint at or past this point in history, as
        (function_id, function_name), or None if the history ends before it."""
        row = c.execute(
            sa.select(
                self.tables.operation_outputs.c.function_id,
                self.tables.operation_outputs.c.function_name,
            )
            .where(
                *self._wf(self.tables.operation_outputs, workflow_id),
                self.tables.operation_outputs.c.function_id >= function_id,
            )
            .order_by(self.tables.operation_outputs.c.function_id)
            .limit(1)
        ).first()
        return None if row is None else (row[0], row[1])

    @db_retry()
    def get_checkpoint_at_or_after(
        self, *, workflow_id: str, function_id: int
    ) -> Optional[Tuple[int, str]]:
        """The earliest checkpoint at or past this point in history, as
        (function_id, function_name), or None if the history ends before it."""
        with self.engine.begin() as c:
            return self._checkpoint_at_or_after_txn(c, workflow_id, function_id)

    @db_retry()
    def patch(self, *, workflow_id: str, function_id: int, patch_name: str) -> bool:
        """If the history ends before this point, insert a patch marker and
        return True. If a checkpoint is recorded here, return whether it is this
        patch marker. If the history has a checkpoint past this point but none
        here, the execution reached it on pre-patch code, so return False."""
        with self.engine.begin() as c:
            checkpoint = self._checkpoint_at_or_after_txn(c, workflow_id, function_id)
            if checkpoint is not None:
                checkpoint_id, checkpoint_name = checkpoint
                # Either we found the patch (new code) or the workflow is an old execution that recorded a future checkpoint
                return checkpoint_id == function_id and checkpoint_name == patch_name
            else:
                result: OperationResultInternal = {
                    "workflow_uuid": workflow_id,
                    "function_id": function_id,
                    "function_name": patch_name,
                    "output": None,
                    "error": None,
                    "serialization": None,
                    "started_at_epoch_ms": int(time.time() * 1000),
                    "child_workflow_id": None,
                }
                self._record_operation_result_txn(result, int(time.time() * 1000), c)
                return True

    @db_retry()
    def deprecate_patch(
        self, *, workflow_id: str, function_id: int, patch_name: str
    ) -> bool:
        """Respect patch markers in history, but do not introduce new patch markers"""
        with self.engine.begin() as c:
            checkpoint_name: str | None = c.execute(
                sa.select(self.tables.operation_outputs.c.function_name).where(
                    *self._wf(self.tables.operation_outputs, workflow_id),
                    self.tables.operation_outputs.c.function_id == function_id,
                )
            ).scalar()
            return checkpoint_name == patch_name

    def _get_direct_children(self, workflow_ids: list[str]) -> list[str]:
        """
        Get the immediate (one-level) child workflow IDs for a set of workflows.

        Args:
            workflow_ids: The workflow UUIDs to get the direct children of

        Returns:
            A list of the direct child workflow IDs
        """
        if not workflow_ids:
            return []
        with self.engine.begin() as c:
            return self._direct_children_txn(c, workflow_ids)

    def _direct_children_txn(
        self, c: sa.Connection, workflow_ids: list[str]
    ) -> list[str]:
        """_get_direct_children on the caller's connection, joining its transaction."""
        if not workflow_ids:
            return []
        child_rows = c.execute(
            sa.select(self.tables.workflow_status.c.workflow_uuid).where(
                self.tables.workflow_status.c.parent_workflow_id.in_(workflow_ids)
            )
        ).fetchall()
        return [row[0] for row in child_rows]

    @db_retry()
    def get_workflow_children(self, workflow_id: str) -> list[str]:
        """
        Recursively get all child workflow IDs for a workflow.

        Args:
            workflow_id: The workflow UUID to get children for

        Returns:
            A list of all child (and grandchild, etc.) workflow IDs
        """
        descendants: set[str] = set()
        frontier: list[str] = [workflow_id]
        while frontier:
            children = self._get_direct_children(frontier)
            frontier = [c for c in children if c not in descendants]
            descendants.update(frontier)
        return list(descendants)

    # ── Schedule CRUD ─────────────────────────────────────────────

    def create_schedule(
        self, schedule: WorkflowSchedule, conn: Optional[sa.Connection] = None
    ) -> None:
        def _do(c: sa.Connection) -> None:
            owner = self._resolve_row_owner(
                c,
                self.tables.workflow_schedules,
                self.tables.workflow_schedules.c.schedule_name,
                schedule["schedule_name"],
                schedule.get("application_name"),
                "Schedule",
            )
            try:
                c.execute(
                    sa.insert(self.tables.workflow_schedules).values(
                        **self._global_values(),
                        **self._schedule_values(schedule),
                        schedule_id=schedule["schedule_id"],
                        schedule_name=schedule["schedule_name"],
                        workflow_name=schedule["workflow_name"],
                        workflow_class_name=schedule["workflow_class_name"],
                        schedule=schedule["schedule"],
                        status=schedule["status"],
                        context=schedule["context"],
                        last_fired_at=schedule.get("last_fired_at"),
                        automatic_backfill=schedule.get("automatic_backfill", False),
                        cron_timezone=schedule.get("cron_timezone"),
                        queue_name=schedule.get("queue_name"),
                        application_name=owner,
                        object_name=schedule.get("object_name"),
                        object_id=schedule.get("object_id"),
                        queue_partition_key=schedule.get("queue_partition_key"),
                    )
                )
            except sa.exc.IntegrityError:
                raise DBOSException(
                    f"Schedule '{schedule['schedule_name']}' already exists"
                )

        if conn is not None:
            _do(conn)
        else:
            with self.engine.begin() as c:
                _do(c)

    def upsert_schedule(
        self, schedule: WorkflowSchedule, conn: Optional[sa.Connection] = None
    ) -> None:
        # Idempotent upsert by schedule_name; preserves schedule_id, status, and last_fired_at on conflict. The scheduler loop detects the changed definition and restarts the thread.
        def _do(c: sa.Connection) -> None:
            owner = self._resolve_row_owner(
                c,
                self.tables.workflow_schedules,
                self.tables.workflow_schedules.c.schedule_name,
                schedule["schedule_name"],
                schedule.get("application_name"),
                "Schedule",
            )
            c.execute(
                self.dialect.insert(self.tables.workflow_schedules)
                .values(
                    **self._global_values(),
                    **self._schedule_values(schedule),
                    schedule_id=schedule["schedule_id"],
                    schedule_name=schedule["schedule_name"],
                    workflow_name=schedule["workflow_name"],
                    workflow_class_name=schedule["workflow_class_name"],
                    schedule=schedule["schedule"],
                    status=schedule["status"],
                    context=schedule["context"],
                    last_fired_at=schedule.get("last_fired_at"),
                    automatic_backfill=schedule.get("automatic_backfill", False),
                    cron_timezone=schedule.get("cron_timezone"),
                    queue_name=schedule.get("queue_name"),
                    application_name=owner,
                    object_name=schedule.get("object_name"),
                    object_id=schedule.get("object_id"),
                    queue_partition_key=schedule.get("queue_partition_key"),
                )
                .on_conflict_do_update(
                    index_elements=self._key_conflict("schedule_name"),
                    set_={
                        **self._schedule_values(schedule),
                        "workflow_name": schedule["workflow_name"],
                        "workflow_class_name": schedule["workflow_class_name"],
                        "schedule": schedule["schedule"],
                        "context": schedule["context"],
                        "automatic_backfill": schedule.get("automatic_backfill", False),
                        "cron_timezone": schedule.get("cron_timezone"),
                        "queue_name": schedule.get("queue_name"),
                        "object_name": schedule.get("object_name"),
                        "object_id": schedule.get("object_id"),
                        "queue_partition_key": schedule.get("queue_partition_key"),
                        # Claim only an unclaimed row, so a registration landing between the check above and this write keeps the name it took.
                        "application_name": sa.func.coalesce(
                            self.tables.workflow_schedules.c.application_name, owner
                        ),
                    },
                )
            )
            # Read back, since the guard above is silent about why it declined to claim.
            self._resolve_row_owner(
                c,
                self.tables.workflow_schedules,
                self.tables.workflow_schedules.c.schedule_name,
                schedule["schedule_name"],
                schedule.get("application_name"),
                "Schedule",
            )

        if conn is not None:
            _do(conn)
        else:
            with self.engine.begin() as c:
                _do(c)

    def list_schedules(
        self,
        *,
        status: Optional[Union[str, List[str]]] = None,
        workflow_name: Optional[Union[str, List[str]]] = None,
        schedule_name_prefix: Optional[Union[str, List[str]]] = None,
        application_name: Optional[Union[str, List[str]]] = None,
        conn: Optional[sa.Connection] = None,
    ) -> List[WorkflowSchedule]:
        """List only schedules owned by these applications, plus unclaimed ones.
        By default, only list this application's schedules."""
        return self._list_schedules(
            self._observability_filter(
                self.tables.workflow_schedules.c.application_name, application_name
            ),
            status=status,
            workflow_name=workflow_name,
            schedule_name_prefix=schedule_name_prefix,
            conn=conn,
        )

    def _schedule_columns(
        self, key_column: Optional[sa.ColumnElement[Any]]
    ) -> List[sa.ColumnElement[Any]]:
        ws = self.tables.workflow_schedules
        return [
            ws.c.schedule_id,
            ws.c.schedule_name,
            ws.c.workflow_name,
            ws.c.workflow_class_name,
            ws.c.schedule,
            ws.c.status,
            ws.c.context,
            ws.c.last_fired_at,
            ws.c.automatic_backfill,
            ws.c.cron_timezone,
            ws.c.queue_name,
            ws.c.application_name,
            ws.c.object_name,
            ws.c.object_id,
            ws.c.queue_partition_key,
            *([key_column.label("shard_key")] if key_column is not None else []),
        ]

    @staticmethod
    def _schedule_from_row(m: Any) -> WorkflowSchedule:
        """Keyed by column name, so adding a column cannot shift the others."""
        return WorkflowSchedule(
            schedule_id=m["schedule_id"],
            schedule_name=m["schedule_name"],
            workflow_name=m["workflow_name"],
            workflow_class_name=m["workflow_class_name"],
            schedule=m["schedule"],
            status=m["status"],
            context=m["context"],
            last_fired_at=m["last_fired_at"],
            automatic_backfill=bool(m["automatic_backfill"]),
            cron_timezone=m["cron_timezone"],
            queue_name=m["queue_name"],
            application_name=m["application_name"],
            shard_key=m["shard_key"] if "shard_key" in m else None,
            object_name=m["object_name"],
            object_id=m["object_id"],
            queue_partition_key=m["queue_partition_key"],
        )

    def _list_schedules(
        self,
        scope: sa.ColumnElement[bool],
        *,
        status: Optional[Union[str, List[str]]] = None,
        workflow_name: Optional[Union[str, List[str]]] = None,
        schedule_name_prefix: Optional[Union[str, List[str]]] = None,
        conn: Optional[sa.Connection] = None,
    ) -> List[WorkflowSchedule]:
        key_column = self._schedule_key_column()

        def _do(c: sa.Connection) -> List[WorkflowSchedule]:
            query = sa.select(*self._schedule_columns(key_column)).where(
                *self._global(self.tables.workflow_schedules), scope
            )
            if status is not None:
                vals = [status] if isinstance(status, str) else status
                query = query.where(self.tables.workflow_schedules.c.status.in_(vals))
            if workflow_name is not None:
                vals = (
                    [workflow_name] if isinstance(workflow_name, str) else workflow_name
                )
                query = query.where(
                    self.tables.workflow_schedules.c.workflow_name.in_(vals)
                )
            if schedule_name_prefix is not None:
                prefixes = (
                    [schedule_name_prefix]
                    if isinstance(schedule_name_prefix, str)
                    else schedule_name_prefix
                )
                query = query.where(
                    sa.or_(
                        *(
                            self.tables.workflow_schedules.c.schedule_name.startswith(p)
                            for p in prefixes
                        )
                    )
                )
            rows = c.execute(query).fetchall()
            return [self._schedule_from_row(row._mapping) for row in rows]

        if conn is not None:
            return _do(conn)
        with self.engine.begin() as c:
            return _do(c)

    def get_schedule(
        self, name: str, conn: Optional[sa.Connection] = None
    ) -> Optional[WorkflowSchedule]:
        key_column = self._schedule_key_column()

        def _do(c: sa.Connection) -> Optional[WorkflowSchedule]:
            row = c.execute(
                sa.select(*self._schedule_columns(key_column)).where(
                    *self._global(self.tables.workflow_schedules),
                    self.tables.workflow_schedules.c.schedule_name == name,
                )
            ).fetchone()
            if row is None:
                return None
            return self._schedule_from_row(row._mapping)

        if conn is not None:
            return _do(conn)
        with self.engine.begin() as c:
            return _do(c)

    def _set_schedule_status(
        self, name: str, status: str, conn: Optional[sa.Connection] = None
    ) -> None:
        def _do(c: sa.Connection) -> None:
            c.execute(
                sa.update(self.tables.workflow_schedules)
                .where(
                    *self._global(self.tables.workflow_schedules),
                    self.tables.workflow_schedules.c.schedule_name == name,
                )
                .values(status=status)
            )

        if conn is not None:
            _do(conn)
        else:
            with self.engine.begin() as c:
                _do(c)

    def pause_schedule(self, name: str, conn: Optional[sa.Connection] = None) -> None:
        self._set_schedule_status(name, "PAUSED", conn)

    def resume_schedule(self, name: str, conn: Optional[sa.Connection] = None) -> None:
        self._set_schedule_status(name, "ACTIVE", conn)

    def update_last_fired_at(self, name: str, last_fired_at: str) -> None:
        with self.engine.begin() as c:
            c.execute(
                sa.update(self.tables.workflow_schedules)
                .where(
                    *self._global(self.tables.workflow_schedules),
                    self.tables.workflow_schedules.c.schedule_name == name,
                )
                .values(last_fired_at=last_fired_at)
            )

    def delete_schedule(self, name: str, conn: Optional[sa.Connection] = None) -> None:
        def _do(c: sa.Connection) -> None:
            c.execute(
                sa.delete(self.tables.workflow_schedules).where(
                    *self._global(self.tables.workflow_schedules),
                    self.tables.workflow_schedules.c.schedule_name == name,
                )
            )

        if conn is not None:
            _do(conn)
        else:
            with self.engine.begin() as c:
                _do(c)

    # ── Application Version CRUD ────────────────────────────────

    def create_application_version(
        self, version_name: str, application_name: Optional[str] = None
    ) -> None:
        """Register this version, claiming the row if nobody owns it yet so a pinned version
        does not stay unclaimed. A peer's name is a collision, which is why this raises.
        """
        owner = application_name if application_name is not None else self.app_name
        av = self.tables.application_versions
        with self.engine.begin() as c:
            # Claim a pre-upgrade row in place, so the version is not recreated or retimed.
            claimed = c.execute(
                sa.update(av)
                .where(*self._global(av))
                .where(av.c.version_name == version_name)
                .where(av.c.application_name.is_(None))
                .values(application_name=owner)
            ).rowcount
            if not claimed:
                # Targetless DO NOTHING: names no arbiter, so it survives version_name's uniqueness being dropped while still absorbing a concurrent registrar.
                c.execute(
                    self.dialect.insert(av)
                    .values(
                        **self._global_values(),
                        version_id=generate_uuid(),
                        version_name=version_name,
                        application_name=owner,
                    )
                    .on_conflict_do_nothing()
                )
            # Read back, since the writes above are silent about why they declined to claim.
            self._resolve_row_owner(
                c, av, av.c.version_name, version_name, owner, "Application version"
            )

    def update_application_version_timestamp(
        self,
        version_name: str,
        new_timestamp: int,
        application_name: Optional[str] = None,
        conn: Optional[sa.Connection] = None,
    ) -> None:
        """Promote a version to latest. Promoting a peer's is a collision, not a retiming;
        promotion claims an unclaimed row, which would otherwise be every peer's latest.

        Runs on ``conn`` if given, joining its transaction.
        """
        owner = application_name if application_name is not None else self.app_name
        av = self.tables.application_versions

        def _do(c: sa.Connection) -> None:
            resolved = self._resolve_row_owner(
                c,
                av,
                av.c.version_name,
                version_name,
                owner,
                "Application version",
            )
            # Scoped to the row this writer resolved to: once version_name is no longer globally unique, a bare name match would retime every peer's version.
            scope: sa.ColumnElement[bool] = av.c.application_name.is_(None)
            if resolved is not None:
                scope = sa.or_(av.c.application_name == resolved, scope)
            c.execute(
                sa.update(av)
                .where(*self._global(av))
                .where(av.c.version_name == version_name)
                .where(scope)
                .values(version_timestamp=new_timestamp, application_name=resolved)
            )

        if conn is not None:
            _do(conn)
        else:
            with self.engine.begin() as c:
                _do(c)

    @db_retry()
    def list_application_versions(self) -> List[VersionInfo]:
        with self._observability_query() as c:
            rows = c.execute(
                sa.select(
                    self.tables.application_versions.c.version_id,
                    self.tables.application_versions.c.version_name,
                    self.tables.application_versions.c.version_timestamp,
                    self.tables.application_versions.c.created_at,
                    self.tables.application_versions.c.application_name,
                )
                .where(*self._global(self.tables.application_versions))
                .where(
                    self._name_filter(
                        self.tables.application_versions.c.application_name,
                        self.app_name,
                    )
                )
                .order_by(self.tables.application_versions.c.version_timestamp.desc())
            ).fetchall()

        return [
            VersionInfo(
                version_id=row[0],
                version_name=row[1],
                version_timestamp=row[2],
                created_at=row[3],
                application_name=row[4],
            )
            for row in rows
        ]

    # ── Queue Registration ──────────────────────────────────────

    def get_queue(
        self,
        name: str,
        *,
        client_system_database: Optional["SystemDatabase"] = None,
        conn: Optional[sa.Connection] = None,
    ) -> Optional["Queue"]:
        def _do(c: sa.Connection) -> Optional["Queue"]:
            row = c.execute(
                sa.select(self.tables.queues).where(
                    *self._global(self.tables.queues), self.tables.queues.c.name == name
                )
            ).fetchone()
            if row is None:
                return None
            return queue_from_db_row(row, client_system_database=client_system_database)

        if conn is not None:
            return _do(conn)

        @db_retry(sys_db=self)
        def read() -> Optional["Queue"]:
            with self.engine.begin() as c:
                return _do(c)

        return read()

    @db_retry()
    def list_queues(
        self,
        *,
        application_name: Optional[Union[str, List[str]]] = None,
        client_system_database: Optional["SystemDatabase"] = None,
    ) -> List["Queue"]:
        """List only queues owned by these applications, plus unclaimed ones.
        By default, only list this application's queues."""
        with self.engine.begin() as c:
            rows = c.execute(
                sa.select(self.tables.queues).where(
                    *self._global(self.tables.queues),
                    self._observability_filter(
                        self.tables.queues.c.application_name, application_name
                    ),
                )
            ).fetchall()
            return [
                queue_from_db_row(row, client_system_database=client_system_database)
                for row in rows
            ]

    def delete_queue(self, name: str, *, conn: Optional[sa.Connection] = None) -> None:
        """Delete a queue's row, if it exists."""

        def _do(c: sa.Connection) -> None:
            c.execute(
                sa.delete(self.tables.queues).where(
                    *self._global(self.tables.queues), self.tables.queues.c.name == name
                )
            )

        if conn is not None:
            _do(conn)
            return

        @db_retry(sys_db=self)
        def _standalone() -> None:
            with self.engine.begin() as c:
                _do(c)

        _standalone()

    @db_retry()
    def update_queue(self, name: str, fields: Dict[str, Any]) -> None:
        """Apply a partial update to a queue's row."""
        if not fields:
            return
        values = dict(fields)
        values["updated_at"] = int(time.time() * 1000)
        with self.engine.begin() as c:
            c.execute(
                sa.update(self.tables.queues)
                .where(*self._global(self.tables.queues))
                .where(self.tables.queues.c.name == name)
                .values(**values)
            )

    def upsert_queue(
        self,
        *,
        name: str,
        concurrency: Optional[int],
        worker_concurrency: Optional[int],
        rate_limit_max: Optional[int],
        rate_limit_period_sec: Optional[float],
        polling_interval_sec: float,
        update_existing: bool,
        application_name: Optional[str] = None,
        partition_concurrency: Optional[int] = None,
        partition_worker_concurrency: Optional[int] = None,
        partition_rate_limit_max: Optional[int] = None,
        partition_rate_limit_period_sec: Optional[float] = None,
        conn: Optional[sa.Connection] = None,
    ) -> bool:
        """Upsert a queue row. Returns True iff a new row was inserted (i.e.
        the queue did not previously exist). False if the row already existed,
        regardless of whether it was updated."""
        owner = application_name if application_name is not None else self.app_name
        values = {
            "name": name,
            "concurrency": concurrency,
            "worker_concurrency": worker_concurrency,
            "rate_limit_max": rate_limit_max,
            "rate_limit_period_sec": rate_limit_period_sec,
            # Legacy columns, still read by other SDKs. Every queue is a priority
            # queue now, and any per-partition limit implies partitioning.
            "priority_enabled": True,
            "partition_queue": partition_concurrency is not None
            or partition_worker_concurrency is not None
            or partition_rate_limit_max is not None,
            "partition_concurrency": partition_concurrency,
            "partition_worker_concurrency": partition_worker_concurrency,
            "partition_rate_limit_max": partition_rate_limit_max,
            "partition_rate_limit_period_sec": partition_rate_limit_period_sec,
            "polling_interval_sec": polling_interval_sec,
            "updated_at": int(time.time() * 1000),
            "application_name": owner,
        }

        def _do(c: sa.Connection) -> bool:
            existed = (
                c.execute(
                    sa.select(self.tables.queues.c.name).where(
                        *self._global(self.tables.queues),
                        self.tables.queues.c.name == name,
                    )
                ).fetchone()
                is not None
            )
            # A name collision is a conflict in every mode: the name is the queue's address.
            values["application_name"] = self._resolve_row_owner(
                c,
                self.tables.queues,
                self.tables.queues.c.name,
                name,
                owner,
                "Queue",
            )
            stmt = self.dialect.insert(self.tables.queues).values(
                **self._global_values(), **values
            )
            if update_existing:
                update_set: Dict[str, Any] = {
                    k: v for k, v in values.items() if k != "name"
                }
                # Claim only an unclaimed row, so a registration landing between the check above and this write keeps the name it just took.
                update_set["application_name"] = sa.func.coalesce(
                    self.tables.queues.c.application_name, values["application_name"]
                )
                stmt = stmt.on_conflict_do_update(
                    index_elements=self._key_conflict("name"),
                    set_=update_set,
                )
            else:
                stmt = stmt.on_conflict_do_nothing(
                    index_elements=self._key_conflict("name")
                )
            c.execute(stmt)
            # Read back, since the guard above is silent about why it declined to claim.
            self._resolve_row_owner(
                c,
                self.tables.queues,
                self.tables.queues.c.name,
                name,
                owner,
                "Queue",
            )
            return not existed

        if conn is not None:
            return _do(conn)

        @db_retry(sys_db=self)
        def _standalone() -> bool:
            with self.engine.begin() as c:
                return _do(c)

        return _standalone()

    def get_latest_application_version(
        self,
        application_name: Optional[str] = None,
        *,
        conn: Optional[sa.Connection] = None,
    ) -> VersionInfo:
        """Latest version registered by an application. Defaults to this handle's, so
        a caller acting for another one — firing its schedule — must name it."""
        owner = application_name if application_name is not None else self.app_name

        def _do(c: sa.Connection) -> VersionInfo:
            row = self._latest_application_version(c, owner)
            if row is None:
                raise DBOSException("No application versions found")
            return VersionInfo(
                version_id=row[0],
                version_name=row[1],
                version_timestamp=row[2],
                created_at=row[3],
                application_name=row[4],
            )

        if conn is not None:
            return _do(conn)

        @db_retry(sys_db=self)
        def _standalone() -> VersionInfo:
            with self.engine.begin() as c:
                return _do(c)

        return _standalone()

    # ── Application Rename ──────────────────────────────────────

    # Rows a rename must move atomically: a half-owned application dequeues work whose version row it can no longer see.
    _RENAME_ATOMIC_STATUSES = [
        WorkflowStatusString.PENDING.value,
        WorkflowStatusString.ENQUEUED.value,
        WorkflowStatusString.DELAYED.value,
        WorkflowStatusString.SUSPENDED.value,
    ]

    @staticmethod
    def _rename_source(
        col: sa.ColumnElement[Any],
        old_name: Optional[str],
        adopt_unclaimed_rows: bool,
    ) -> sa.ColumnElement[bool]:
        """Rows a rename moves: an application's own, unclaimed ones, or both. Unlike
        _name_filter, unclaimed rows are not implied; they move only when asked."""
        clauses = []
        if old_name is not None:
            clauses.append(col == old_name)
        if adopt_unclaimed_rows:
            clauses.append(col.is_(None))
        # Callers validate that at least one source is named.
        return sa.or_(*clauses)

    def _rename_rows_in_batches(
        self,
        table: sa.Table,
        key_col: sa.ColumnElement[Any],
        old_name: Optional[str],
        new_name: str,
        batch_size: Optional[int],
        adopt_unclaimed_rows: bool,
    ) -> int:
        """Re-own a table's rows in half-open key ranges, so a long history neither
        moves in one transaction nor rescans what it already moved; a re-run resumes."""
        predicate = self._rename_source(
            table.c.application_name, old_name, adopt_unclaimed_rows
        )
        if batch_size is None:
            with self.engine.begin() as c:
                return c.execute(
                    sa.update(table).where(predicate).values(application_name=new_name)
                ).rowcount
        total = 0
        # Ranges, not LIMIT: a LIMIT repages every row already moved, and an IN list of keys plans as a whole-table hash join.
        watermark: Optional[Any] = None
        while True:
            scope = (
                predicate
                if watermark is None
                else sa.and_(predicate, key_col > watermark)
            )
            with self.engine.begin() as c:
                # The batch_size-th matching key bounds this range; distinct, so a key's rows are never split across batches.
                upper = c.execute(
                    sa.select(key_col)
                    .where(scope)
                    .distinct()
                    .order_by(key_col)
                    .limit(1)
                    .offset(batch_size - 1)
                ).scalar()
                # The final batch drops the watermark, so rows that appeared below it still move.
                batch = predicate if upper is None else sa.and_(scope, key_col <= upper)
                total += c.execute(
                    sa.update(table).where(batch).values(application_name=new_name)
                ).rowcount
            # Fewer than a full batch remained, so that update took the rest.
            if upper is None:
                return total
            watermark = upper

    @db_retry()
    def rename_application(
        self,
        old_name: Optional[str],
        new_name: str,
        *,
        batch_size: Optional[int] = DEFAULT_RENAME_BATCH_SIZE,
        adopt_unclaimed_rows: bool = False,
    ) -> ApplicationRowCounts:
        """Give ``new_name`` ownership of rows ``old_name`` holds, of unclaimed rows, or
        of both. The renamed application must be stopped, or its dequeues race this."""
        from ._dbos_config import _is_valid_app_name

        if old_name is not None and not old_name:
            raise DBOSException("The application's previous name cannot be empty.")
        if old_name is None and not adopt_unclaimed_rows:
            raise DBOSException(
                "Nothing to re-own: name the application to rename, adopt unclaimed "
                "rows, or both."
            )
        if not _is_valid_app_name(new_name):
            raise DBOSException(
                f"Invalid application name '{new_name}'. Application names must be "
                "between 3 and 256 characters long and contain only lowercase letters, "
                "numbers, dashes, and underscores."
            )
        if old_name == new_name:
            raise DBOSException(
                f"Application '{new_name}' already holds that name; nothing to rename."
            )
        if batch_size is not None and batch_size < 1:
            raise ValueError(f"batch_size must be a positive integer, got {batch_size}")

        ws = self.tables.workflow_status
        # Never a merge: queue, schedule, and version names are globally unique whatever their owner, so this cannot collide.
        with self.engine.begin() as c:

            def move(table: sa.Table, *extra: sa.ColumnElement[bool]) -> int:
                return c.execute(
                    sa.update(table)
                    .where(
                        self._rename_source(
                            table.c.application_name, old_name, adopt_unclaimed_rows
                        ),
                        *extra,
                    )
                    .values(application_name=new_name)
                ).rowcount

            queues = move(self.tables.queues, *self._global(self.tables.queues))
            schedules = move(
                self.tables.workflow_schedules,
                *self._global(self.tables.workflow_schedules),
            )
            versions = move(
                self.tables.application_versions,
                *self._global(self.tables.application_versions),
            )
            in_flight = move(ws, ws.c.status.in_(self._RENAME_ATOMIC_STATUSES))
            # Object state is never unclaimed: every application that writes it has a name.
            dos = self.tables.durable_object_state
            object_state = (
                c.execute(
                    sa.update(dos)
                    .where(dos.c.application_name == old_name)
                    .values(application_name=new_name)
                ).rowcount
                if old_name is not None
                else 0
            )

        # Only terminal rows are left to match, and they scope observability and GC alone, so they may lag behind the commit above.
        terminal = self._rename_rows_in_batches(
            ws, ws.c.workflow_uuid, old_name, new_name, batch_size, adopt_unclaimed_rows
        )
        oo = self.tables.operation_outputs
        steps = self._rename_rows_in_batches(
            oo, oo.c.workflow_uuid, old_name, new_name, batch_size, adopt_unclaimed_rows
        )
        return ApplicationRowCounts(
            queues=queues,
            schedules=schedules,
            versions=versions,
            workflows=in_flight + terminal,
            steps=steps,
            object_state=object_state,
        )

    def call_txn_as_step(
        self,
        workflow_uuid: str,
        function_id: int,
        function_name: str,
        op: Callable[[sa.Connection], T],
        *,
        before: Optional[Callable[[], None]] = None,
        record_as: Optional[Callable[[], Optional[str]]] = None,
    ) -> T:
        # record_as names the format to checkpoint op's result in, once op has run; None means the app's.
        start_time = int(time.time() * 1000)
        if before is not None:
            # Work outside the system database runs before its transaction opens, and not on replay.
            recorded_first = self.check_operation_execution(
                workflow_uuid, function_id, function_name
            )
            if recorded_first is not None:
                return cast(
                    SystemDatabase.T,
                    self._replay_recorded(recorded_first, function_name),
                )
            try:
                before()
            except Exception as e:
                self._record_operation_error(
                    workflow_uuid, function_id, function_name, start_time, e
                )
                raise
        # The latest attempt's operation failure, told apart from a check or checkpoint failure.
        op_error: Optional[Exception] = None

        @db_retry(sys_db=self)
        def attempt() -> Tuple[Optional[RecordedResult], Any]:
            nonlocal op_error
            op_error = None
            with self.engine.begin() as c:
                recorded = self._check_operation_execution_txn(
                    workflow_uuid, function_id, function_name, conn=c
                )
                if recorded is not None:
                    return recorded, None
                try:
                    result = op(c)
                except Exception as e:
                    op_error = e
                    raise
                record = record_as() if record_as is not None else None
                serval, serialization = serialize_value_as(
                    result, record or self.serializer.name(), self.serializer
                )
                output: OperationResultInternal = {
                    "workflow_uuid": workflow_uuid,
                    "function_id": function_id,
                    "function_name": function_name,
                    "started_at_epoch_ms": start_time,
                    "output": serval,
                    "serialization": serialization,
                    "error": None,
                    "child_workflow_id": None,
                }
                self._record_operation_result_txn(
                    output, int(time.time() * 1000), conn=c
                )
                return None, result

        try:
            recorded, result = attempt()
        except Exception as e:
            # Retries are done and the transaction rolled back, so record the operation's own failure separately.
            if e is op_error:
                self._record_operation_error(
                    workflow_uuid, function_id, function_name, start_time, e
                )
            raise
        if recorded is not None:
            return cast(
                SystemDatabase.T, self._replay_recorded(recorded, function_name)
            )
        DebugTriggers.debug_trigger_point(DebugTriggers.DEBUG_TRIGGER_STEP_COMMIT)
        return cast(SystemDatabase.T, result)

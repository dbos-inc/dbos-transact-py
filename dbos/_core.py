import asyncio
import contextvars
import copy
import functools
import inspect
import json
import math
import sys
import threading
import time
import uuid
from collections import deque
from concurrent.futures import Future
from contextlib import AbstractContextManager, nullcontext
from functools import wraps
from types import TracebackType
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Awaitable,
    Callable,
    Coroutine,
    Deque,
    Generator,
    Generic,
    List,
    Literal,
    NamedTuple,
    Optional,
    ParamSpec,
    Tuple,
    Type,
    TypedDict,
    TypeVar,
    Union,
    cast,
)

from dbos._outcome import DeferredResult, Immediate, NoResult, Outcome, Pending
from dbos._utils import GlobalParams

from ._context import (
    OTEL_CARRIER_ATTRIBUTE,
    DBOSAssumeRole,
    DBOSContext,
    DBOSContextSetAuth,
    DuplicationPolicy,
    EnterDBOSStepCtx,
    EnterDBOSStepRetry,
    EnterDBOSWorkflow,
    SetEnqueueOptions,
    SetShardKey,
    SetWorkflowID,
    TracedAttributes,
    WorkflowIDReusePolicy,
    WorkflowStartOptions,
    assert_current_dbos_context,
    child_workflow_id,
    current_owner_xid,
    extract_trace_context,
    get_local_dbos_context,
    get_workflow_start_options,
    otel_carrier_from_attributes,
    restore_otel_carrier,
)
from ._enqueue_options import (
    EnqueueOptions,
    build_enqueue_status,
    validate_duplication_policy,
)
from ._error import (
    DBOSAwaitedWorkflowCancelledError,
    DBOSException,
    DBOSMaxStepRetriesExceeded,
    DBOSNonExistentWorkflowError,
    DBOSNotAuthorizedError,
    DBOSQueueDeduplicatedError,
    DBOSRecoveryError,
    DBOSStepTimeoutError,
    DBOSStreamNondeterminismError,
    DBOSStreamTimeoutError,
    DBOSUnserializableStepError,
    DBOSWorkflowCancelledError,
    DBOSWorkflowConflictIDError,
    DBOSWorkflowFunctionNotFoundError,
    DBOSWorkflowIDInUseError,
    DBOSWorkflowSuspendedError,
    MaxRecoveryAttemptsExceededError,
)
from ._event_loop import retrieve_future_exception
from ._logger import dbos_logger
from ._registrations import (
    DEFAULT_MAX_RECOVERY_ATTEMPTS,
    DBOSFuncInfo,
    DBOSFuncType,
    ValidateArgsCallable,
    get_config_name,
    get_dbos_class_name,
    get_dbos_func_name,
    get_func_info,
    get_object_identity,
    get_or_create_func_info,
    object_class,
    set_dbos_func_name,
    set_func_info,
    workflow_serialization_type,
)
from ._roles import check_required_roles
from ._serialization import (
    DBOSPortableJSON,
    Serializer,
    WorkflowInputs,
    WorkflowSerializationFormat,
    _safe_str,
    coerce_portable_args_to_hints,
    deserialize_args,
    deserialize_exception,
    deserialize_value,
    serialize_args,
    serialize_exception,
    serialize_value,
    serialize_value_as,
)
from ._shard_keys import bind_shard_keys
from ._sys_db import (
    EnqueueOptionsInternal,
    OperationResultInternal,
    SendMessage,
    SystemDatabase,
    WorkflowStatus,
    WorkflowStatusInternal,
    WorkflowStatusString,
    _dbos_stream_closed_sentinel,
    _no_stream_value,
    is_serialized_stream_closed_sentinel,
    is_stream_closed_sentinel,
    workflow_is_active,
)
from ._tracer import dbos_tracer

if TYPE_CHECKING:
    from contextvars import Token

    from opentelemetry.context import Context as OtelContext

    from ._dbos import DBOS, DBOSRegistry, WorkflowHandle, WorkflowHandleAsync
    from ._enterprise import Suspend


P = ParamSpec("P")  # A generic type for workflow parameters
R = TypeVar("R", covariant=True)  # A generic type for workflow return values
F = TypeVar("F", bound=Callable[..., Any])

DEFAULT_POLLING_INTERVAL = 1.0


def _deferred_workflow_result(
    dbos: "DBOS",
    workflow_id: str,
    *,
    fail_if_missing: bool = False,
    shard_key: Optional[str] = None,
) -> DeferredResult[Any]:
    """Wait for a workflow's result, deferred so the Outcome layer picks the mode:
    a sync (Immediate) caller blocks in-thread, but an async (Pending) workflow
    awaits on the event loop instead of pinning a thread-pool worker in a blocking
    poll. Pinning could otherwise starve the shared executor and deadlock recovery
    when many async runs wait on other executions: directly-invoked children, or the
    runs that own their outcomes.

    fail_if_missing fails fast for callers that know the row exists, so one that was
    deleted is not polled for forever."""

    # The wait runs later, outside any caller's binding, so it binds the key itself.
    def wait() -> Any:
        with bind_shard_keys({workflow_id: shard_key}):
            return dbos._sys_db.await_workflow_result(
                workflow_id,
                polling_interval=DEFAULT_POLLING_INTERVAL,
                fail_if_missing=fail_if_missing,
            )

    async def wait_async() -> Any:
        with bind_shard_keys({workflow_id: shard_key}):
            return await dbos._sys_db.await_workflow_result_async(
                workflow_id,
                polling_interval=DEFAULT_POLLING_INTERVAL,
                fail_if_missing=fail_if_missing,
            )

    return DeferredResult(wait, wait_async)


class WorkflowHandleFuture(Generic[R]):

    def __init__(
        self,
        workflow_id: str,
        future: Future[R],
        dbos: "DBOS",
        shard_key: Optional[str] = None,
    ):
        self.workflow_id = workflow_id
        self.future = future
        self.dbos = dbos
        self.shard_key = shard_key

    def get_workflow_id(self) -> str:
        return self.workflow_id

    def get_result(
        self,
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> R:
        with bind_shard_keys({self.workflow_id: self.shard_key}):
            if suspend:
                hooks, waiter_id = result_suspend_hooks(
                    self.dbos, get_local_dbos_context()
                )
                hooks.result_suspend(waiter_id, [self.workflow_id])
            return self._get_result(polling_interval_sec)

    def _get_result(self, polling_interval_sec: float) -> R:
        start_time = int(time.time() * 1000)
        try:
            try:
                r = self.future.result()
            # If the handle was cancelled, check the database
            except (
                DBOSWorkflowCancelledError,
                DBOSAwaitedWorkflowCancelledError,
                DBOSWorkflowSuspendedError,
            ):
                r = self.dbos._sys_db.await_workflow_result(
                    self.workflow_id, polling_interval_sec
                )
        except Exception as e:
            serialized_e, serialization = serialize_exception(
                e, None, self.dbos._serializer
            )
            self.dbos._sys_db.record_get_result(
                self.workflow_id,
                None,
                serialized_e,
                serialization,
                started_at_epoch_ms=start_time,
            )
            raise
        serialized_r, serialization = serialize_value(r, None, self.dbos._serializer)
        self.dbos._sys_db.record_get_result(
            self.workflow_id,
            serialized_r,
            None,
            serialization,
            started_at_epoch_ms=start_time,
        )
        return r

    def get_status(self) -> WorkflowStatus:
        stat = self.dbos.get_workflow_status(self.workflow_id, shard_key=self.shard_key)
        if stat is None:
            raise DBOSNonExistentWorkflowError("target", self.workflow_id)
        return stat


class WorkflowHandlePolling(Generic[R]):

    def __init__(self, workflow_id: str, dbos: "DBOS", shard_key: Optional[str] = None):
        self.workflow_id = workflow_id
        self.dbos = dbos
        self.shard_key = shard_key

    def get_workflow_id(self) -> str:
        return self.workflow_id

    def get_result(
        self,
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> R:
        with bind_shard_keys({self.workflow_id: self.shard_key}):
            if suspend:
                hooks, waiter_id = result_suspend_hooks(
                    self.dbos, get_local_dbos_context()
                )
                hooks.result_suspend(waiter_id, [self.workflow_id])
            return self._get_result(polling_interval_sec)

    def _get_result(self, polling_interval_sec: float) -> R:
        start_time = int(time.time() * 1000)
        try:
            r: R = self.dbos._sys_db.await_workflow_result(
                self.workflow_id, polling_interval_sec
            )
        except Exception as e:
            serialized_e, serialization = serialize_exception(
                e, None, self.dbos._serializer
            )
            self.dbos._sys_db.record_get_result(
                self.workflow_id,
                None,
                serialized_e,
                serialization,
                started_at_epoch_ms=start_time,
            )
            raise
        serialized_r, serialization = serialize_value(r, None, self.dbos._serializer)
        self.dbos._sys_db.record_get_result(
            self.workflow_id,
            serialized_r,
            None,
            serialization,
            started_at_epoch_ms=start_time,
        )
        return r

    def get_status(self) -> WorkflowStatus:
        stat = self.dbos.get_workflow_status(self.workflow_id, shard_key=self.shard_key)
        if stat is None:
            raise DBOSNonExistentWorkflowError("target", self.workflow_id)
        return stat


class WorkflowHandleAsyncTask(Generic[R]):

    def __init__(
        self,
        workflow_id: str,
        task: asyncio.Future[R],
        dbos: "DBOS",
        shard_key: Optional[str] = None,
    ):
        self.workflow_id = workflow_id
        self.task = task
        self.dbos = dbos
        self.shard_key = shard_key

    def get_workflow_id(self) -> str:
        return self.workflow_id

    async def get_result(
        self,
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> R:
        with bind_shard_keys({self.workflow_id: self.shard_key}):
            if suspend:
                hooks, waiter_id = result_suspend_hooks(
                    self.dbos, get_local_dbos_context()
                )
                # to_thread copies the context, so the hook sees this execution's owner token.
                await asyncio.to_thread(
                    hooks.result_suspend, waiter_id, [self.workflow_id]
                )
            return await self._get_result(polling_interval_sec)

    async def _get_result(self, polling_interval_sec: float) -> R:
        start_time = int(time.time() * 1000)
        try:
            try:
                # A cancelled waiter must not cancel the shared result future.
                r = await asyncio.shield(self.task)
            # If the handle was cancelled, check the database
            except (
                DBOSWorkflowCancelledError,
                DBOSAwaitedWorkflowCancelledError,
                DBOSWorkflowSuspendedError,
            ):
                r = await self.dbos._sys_db.await_workflow_result_async(
                    self.workflow_id, polling_interval_sec
                )
        except Exception as e:
            serialized_e, serialization = serialize_exception(
                e, None, self.dbos._serializer
            )
            await asyncio.to_thread(
                self.dbos._sys_db.record_get_result,
                self.workflow_id,
                None,
                serialized_e,
                serialization,
                started_at_epoch_ms=start_time,
            )
            raise
        serialized_r, serialization = serialize_value(r, None, self.dbos._serializer)
        await asyncio.to_thread(
            self.dbos._sys_db.record_get_result,
            self.workflow_id,
            serialized_r,
            None,
            serialization,
            started_at_epoch_ms=start_time,
        )
        return r

    async def get_status(self) -> WorkflowStatus:
        stat = await asyncio.to_thread(
            functools.partial(
                self.dbos.get_workflow_status,
                self.workflow_id,
                shard_key=self.shard_key,
            )
        )
        if stat is None:
            raise DBOSNonExistentWorkflowError("target", self.workflow_id)
        return stat


class WorkflowHandleAsyncPolling(Generic[R]):

    def __init__(self, workflow_id: str, dbos: "DBOS", shard_key: Optional[str] = None):
        self.workflow_id = workflow_id
        self.dbos = dbos
        self.shard_key = shard_key

    def get_workflow_id(self) -> str:
        return self.workflow_id

    async def get_result(
        self,
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> R:
        with bind_shard_keys({self.workflow_id: self.shard_key}):
            if suspend:
                hooks, waiter_id = result_suspend_hooks(
                    self.dbos, get_local_dbos_context()
                )
                # to_thread copies the context, so the hook sees this execution's owner token.
                await asyncio.to_thread(
                    hooks.result_suspend, waiter_id, [self.workflow_id]
                )
            return await self._get_result(polling_interval_sec)

    async def _get_result(self, polling_interval_sec: float) -> R:
        start_time = int(time.time() * 1000)
        try:
            r: R = await self.dbos._sys_db.await_workflow_result_async(
                self.workflow_id,
                polling_interval_sec,
            )
        except Exception as e:
            serialized_e, serialization = serialize_exception(
                e, None, self.dbos._serializer
            )
            await asyncio.to_thread(
                self.dbos._sys_db.record_get_result,
                self.workflow_id,
                None,
                serialized_e,
                serialization,
                started_at_epoch_ms=start_time,
            )
            raise
        serialized_r, serialization = serialize_value(r, None, self.dbos._serializer)
        await asyncio.to_thread(
            self.dbos._sys_db.record_get_result,
            self.workflow_id,
            serialized_r,
            None,
            serialization,
            started_at_epoch_ms=start_time,
        )
        return r

    async def get_status(self) -> WorkflowStatus:
        stat = await asyncio.to_thread(
            functools.partial(
                self.dbos.get_workflow_status,
                self.workflow_id,
                shard_key=self.shard_key,
            )
        )
        if stat is None:
            raise DBOSNonExistentWorkflowError("target", self.workflow_id)
        return stat


DEFAULT_MAX_RETRY_INTERVAL_SECONDS: float = 3600  # 1 Hour


class StepOptions(TypedDict, total=False):
    """
    Configuration options for steps.

    Attributes:
        name:
            Optional name for the step.
            If not provided, the function's name will be used.

        retries_allowed:
            Whether the step should be retried on failure.

        interval_seconds:
            Initial delay (in seconds) between retry attempts.

        max_attempts:
            Maximum number of attempts before the step is
            considered failed.

        backoff_rate:
            Multiplier applied to `interval_seconds` after
            each failed attempt (e.g. 2.0 = exponential backoff).

        max_interval_seconds:
            Upper bound (in seconds) on the delay between retry attempts.
            Defaults to 3600 (one hour).

        should_retry:
            Optional predicate called with a raised exception to decide
            whether the step should be retried. If it returns False (or
            an awaitable resolving to False), the exception is re-raised
            immediately without further retries. Async validators are
            only supported for async steps.

        preemptible:
            If True, cancel the (async) step if its workflow is cancelled.
            Only supported for async steps.

        timeout_seconds:
            If set, cancel the (async) step and raise DBOSStepTimeoutError if it
            runs for longer than this many seconds. Only supported for async
            steps. Each retry attempt gets a fresh timeout. Inert outside a
            workflow, where the step runs as a normal function call.

        durable_retries:
            If True, retry the step durably: each attempt and each backoff
            sleep is checkpointed as its own step, so a recovered workflow
            resumes from its last attempt instead of restarting the retries.
    """

    name: Optional[str]
    retries_allowed: bool
    interval_seconds: float
    max_attempts: int
    backoff_rate: float
    max_interval_seconds: float
    should_retry: Optional[Callable[[BaseException], Union[bool, Awaitable[bool]]]]
    preemptible: bool
    timeout_seconds: Optional[float]
    durable_retries: bool


DEFAULT_STEP_OPTIONS: StepOptions = {
    "name": None,
    "retries_allowed": False,
    "interval_seconds": 1.0,
    "max_attempts": 3,
    "backoff_rate": 2.0,
    "max_interval_seconds": DEFAULT_MAX_RETRY_INTERVAL_SECONDS,
    "should_retry": None,
    "preemptible": False,
    "timeout_seconds": None,
    "durable_retries": False,
}


def normalize_step_options(opts: Optional[StepOptions]) -> StepOptions:
    return {**DEFAULT_STEP_OPTIONS, **(opts or {})}


def _attributes_with_otel_carrier(ctx: DBOSContext) -> Optional[dict[str, Any]]:
    """Fold a PropagateOtelContext carrier into the workflow's persisted attributes.

    Held outside the workflow_attributes option so PropagateOtelContext and
    SetWorkflowAttributes nest in either order without clobbering each other.
    """
    options = ctx.start_options
    if options.otel_carrier is None:
        return options.workflow_attributes
    attributes = (
        dict(options.workflow_attributes) if options.workflow_attributes else {}
    )
    attributes[OTEL_CARRIER_ATTRIBUTE] = options.otel_carrier
    return attributes


def _assemble_workflow_status(
    dbos: "DBOS",
    ctx: DBOSContext,
    *,
    inputs: WorkflowInputs,
    wf_name: str,
    class_name: Optional[str],
    config_name: Optional[str],
    queue: Optional[str],
    workflow_timeout_ms: Optional[int],
    workflow_deadline_epoch_ms: Optional[int],
    enqueue_options: Optional[EnqueueOptionsInternal],
    serialization_type: Optional[WorkflowSerializationFormat],
    child_workflow_id: Optional[str] = None,
    object_name: Optional[str] = None,
    object_id: Optional[str] = None,
) -> WorkflowStatusInternal:
    """Build (without persisting) the status row for a new workflow."""
    # If launching child, capture ID before to_thread dispatch, so a concurrent end_workflow() on shutdown can't blank the id read here.
    wfid = (
        child_workflow_id
        if child_workflow_id
        else (
            ctx.workflow_id
            if len(ctx.workflow_id) > 0
            else ctx.id_assigned_for_next_workflow
        )
    )
    if not wfid:
        # An empty id is never valid; fail loudly instead of persisting a row that wedges recovery.
        raise DBOSException(
            "Attempted to initialize a workflow with an empty workflow ID. "
            "The workflow context was likely cleared concurrently (e.g. by "
            "shutdown) while the workflow was being recorded."
        )

    # With a class name or a durable object, the first arg is the instance: do not serialize it
    if (class_name is not None and class_name != "") or object_name is not None:
        inputs = {"args": inputs["args"][1:], "kwargs": inputs["kwargs"]}

    sertype: WorkflowSerializationFormat | None = serialization_type
    if sertype is None or sertype == WorkflowSerializationFormat.DEFAULT:
        sertype = ctx.serialization_type
    serargs, serialization = serialize_args(
        inputs["args"], inputs["kwargs"], sertype, dbos._serializer
    )

    # This application owns what it starts; only a debounce acting for another names one here.
    owner_app = (
        enqueue_options["application_name"]
        if enqueue_options is not None
        and enqueue_options["application_name"] is not None
        else GlobalParams.app_name
    )

    # Initialize a workflow status object from the context
    status: WorkflowStatusInternal = {
        "workflow_uuid": wfid,
        "status": (
            WorkflowStatusString.PENDING.value
            if queue is None
            else (
                WorkflowStatusString.DELAYED.value
                if enqueue_options is not None
                and enqueue_options["delay_until_epoch_ms"] is not None
                else WorkflowStatusString.ENQUEUED.value
            )
        ),
        "name": wf_name,
        "class_name": class_name,
        "config_name": config_name,
        "object_name": object_name,
        "object_id": object_id,
        "app_id": ctx.app_id,
        "app_version": (
            enqueue_options["app_version"]
            if enqueue_options is not None
            and enqueue_options["app_version"] is not None
            # Left unset for another application, whose own latest version must run it.
            else (
                GlobalParams.app_version if owner_app == GlobalParams.app_name else None
            )
        ),
        "executor_id": ctx.executor_id,
        "recovery_attempts": None,
        "authenticated_user": ctx.authenticated_user,
        "authenticated_roles": (
            json.dumps(ctx.authenticated_roles) if ctx.authenticated_roles else None
        ),
        "assumed_role": ctx.assumed_role,
        "queue_name": queue,
        "created_at": None,
        "updated_at": None,
        "workflow_timeout_ms": workflow_timeout_ms,
        "workflow_deadline_epoch_ms": workflow_deadline_epoch_ms,
        "deduplication_id": (
            enqueue_options["deduplication_id"] if enqueue_options is not None else None
        ),
        "priority": (
            (
                enqueue_options["priority"]
                if enqueue_options["priority"] is not None
                else 0
            )
            if enqueue_options is not None
            else 0
        ),
        "inputs": serargs,
        "queue_partition_key": (
            enqueue_options["queue_partition_key"]
            if enqueue_options is not None
            else None
        ),
        "forked_from": None,
        "parent_workflow_id": (
            ctx.parent_workflow_id if len(ctx.parent_workflow_id) > 0 else None
        ),
        "started_at_epoch_ms": None,
        "serialization": serialization,
        "delay_until_epoch_ms": (
            enqueue_options["delay_until_epoch_ms"]
            if enqueue_options is not None
            else None
        ),
        "debounce_deadline_epoch_ms": (
            enqueue_options["debounce_deadline_epoch_ms"]
            if enqueue_options is not None
            else None
        ),
        "is_debounced": (
            enqueue_options["is_debounced"] if enqueue_options is not None else False
        ),
        "attributes": _attributes_with_otel_carrier(ctx),
        # schedule_name is only set by the persistent scheduler, which builds
        # the workflow status directly rather than going through this path.
        "schedule_name": None,
        "application_name": owner_app,
        "shard_key": ctx.shard_key,
    }
    return status


def _init_workflow(
    dbos: "DBOS",
    ctx: DBOSContext,
    *,
    inputs: WorkflowInputs,
    wf_name: str,
    class_name: Optional[str],
    config_name: Optional[str],
    queue: Optional[str],
    workflow_timeout_ms: Optional[int],
    workflow_deadline_epoch_ms: Optional[int],
    enqueue_options: Optional[EnqueueOptionsInternal],
    serialization_type: Optional[WorkflowSerializationFormat],
    child_workflow_id: Optional[str] = None,
    child_start_time_ms: Optional[int] = None,
    duplication_policy: Optional[DuplicationPolicy] = None,
    workflow_id_reuse_policy: Optional[WorkflowIDReusePolicy] = None,
    parent_owner_xid: Optional[str] = None,
    parent_shard_key: Optional[str] = None,
    object_name: Optional[str] = None,
    object_id: Optional[str] = None,
) -> tuple[WorkflowStatusInternal, bool, Optional[str]]:
    """Persist this workflow's initial status row, and for a child its parent's step, in one transaction.

    Returns the status, whether this caller should execute the workflow, and, under
    duplication_policy 'return-existing', the ID of the workflow that already holds
    this deduplication ID (None if this call created the workflow itself).
    """
    # Assembled once, outside the retry loop below.
    status = _assemble_workflow_status(
        dbos,
        ctx,
        inputs=inputs,
        wf_name=wf_name,
        class_name=class_name,
        config_name=config_name,
        queue=queue,
        workflow_timeout_ms=workflow_timeout_ms,
        workflow_deadline_epoch_ms=workflow_deadline_epoch_ms,
        enqueue_options=enqueue_options,
        serialization_type=serialization_type,
        child_workflow_id=child_workflow_id,
        object_name=object_name,
        object_id=object_id,
    )
    wfid = status["workflow_uuid"]
    started_at_epoch_ms = (
        child_start_time_ms
        if child_start_time_ms is not None
        else int(time.time() * 1000)
    )
    # Generated once, so a retried insert recognizes a row it already committed.
    creator_xid = str(uuid.uuid4())

    # Synchronously record the status and inputs for workflows
    while True:
        try:
            if ctx.has_parent():
                wf_status, should_execute = dbos._sys_db.init_child_workflow(
                    status,
                    creator_xid=creator_xid,
                    parent_workflow_id=ctx.parent_workflow_id,
                    parent_function_id=ctx.parent_workflow_fid,
                    function_name=wf_name,
                    started_at_epoch_ms=started_at_epoch_ms,
                    reuse_policy=workflow_id_reuse_policy,
                    parent_owner_xid=parent_owner_xid,
                )
            else:
                wf_status, should_execute = dbos._sys_db.init_workflow(
                    status,
                    creator_xid=creator_xid,
                    reuse_policy=workflow_id_reuse_policy,
                )
            break
        except (DBOSQueueDeduplicatedError, DBOSWorkflowIDInUseError) as e:
            if isinstance(e, DBOSQueueDeduplicatedError) and (
                duplication_policy == "return-existing"
            ):
                existing_id = _deduplicated_workflow_id(dbos, status)
                if existing_id is not None:
                    if ctx.has_parent():
                        # Attached: record the holder as the parent's child, not the error.
                        dbos._sys_db.record_operation_result(
                            {
                                "workflow_uuid": ctx.parent_workflow_id,
                                "function_id": ctx.parent_workflow_fid,
                                "function_name": wf_name,
                                "output": None,
                                "error": None,
                                "serialization": None,
                                "started_at_epoch_ms": started_at_epoch_ms,
                                "child_workflow_id": existing_id,
                            },
                            owner_xid=parent_owner_xid,
                            owner_key=parent_shard_key,
                        )
                    return status, False, existing_id
                continue
            # A step result, so the default format: replay must rebuild the exact type a caller catches.
            sererr, serialization = serialize_exception(e, None, dbos._serializer)
            if ctx.has_parent():
                result: OperationResultInternal = {
                    "workflow_uuid": ctx.parent_workflow_id,
                    "function_id": ctx.parent_workflow_fid,
                    "function_name": wf_name,
                    "output": None,
                    "error": sererr,
                    "serialization": serialization,
                    "started_at_epoch_ms": started_at_epoch_ms,
                    "child_workflow_id": None,
                }
                dbos._sys_db.record_operation_result(
                    result, owner_xid=parent_owner_xid, owner_key=parent_shard_key
                )
            raise

    if should_execute:
        # A direct start's creator token also owns the execution.
        ctx.owner_xid = creator_xid
    ctx.workflow_deadline_epoch_ms = workflow_deadline_epoch_ms
    status["status"] = wf_status
    return status, should_execute, None


def prepare_enqueued_workflow(
    dbos: "DBOS",
    func: "Callable[..., Any]",
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    queue_name: str,
    workflow_id: str,
    queue_partition_key: Optional[str] = None,
) -> WorkflowStatusInternal:
    """Build (without persisting) an ENQUEUED status row for func on queue_name.

    For batch enqueuers (e.g. the Kafka consumer) that persist many rows in one
    transaction via SystemDatabase.init_workflows. Ignores any ambient DBOS
    context: the workflow ID and enqueue options are passed explicitly.
    """
    fself: Optional[object] = None
    if hasattr(func, "__self__"):
        fself = func.__self__
    if fself is not None:
        args = (fself,) + args

    fi = get_func_info(func)
    if fi is None:
        raise DBOSWorkflowFunctionNotFoundError(
            "<NONE>",
            f"{func.__name__} is not a registered workflow function",
        )
    serialization_type = workflow_serialization_type(fi, object_class(fi, args))

    func = cast("Workflow[P, R]", func.__orig_func)  # type: ignore

    inputs: WorkflowInputs = {"args": args, "kwargs": kwargs}
    enqueue_options = EnqueueOptionsInternal(
        deduplication_id=None,
        priority=None,
        app_version=None,
        queue_partition_key=queue_partition_key,
        delay_until_epoch_ms=None,
        debounce_deadline_epoch_ms=None,
        is_debounced=False,
        application_name=None,
    )
    object_name, object_id = get_object_identity(fi, args)
    return _assemble_workflow_status(
        dbos,
        DBOSContext(),  # fresh context: no parent, auth, or attributes
        inputs=inputs,
        wf_name=get_dbos_func_name(func),
        class_name=get_dbos_class_name(fi, func, args),
        config_name=get_config_name(fi, func, args),
        object_name=object_name,
        object_id=object_id,
        queue=queue_name,
        workflow_timeout_ms=None,
        workflow_deadline_epoch_ms=None,
        enqueue_options=enqueue_options,
        serialization_type=serialization_type,
        child_workflow_id=workflow_id,
    )


def _serialize_exception_for_persistence(
    error: Exception,
    serialization: Optional[str],
    serializer: Serializer,
) -> str:
    """Serialize an exception for persisting a workflow's ERROR outcome.

    Serializing an arbitrary user exception can itself fail (e.g. an unpicklable
    attribute, or a broken ``__str__``/``__repr__``). If it does, fall back to a
    plain, always-serializable Exception so the workflow is still terminalized as
    ERROR instead of being left PENDING and re-executed on every recovery. The
    fallback message is built with ``_safe_str`` so a broken ``__str__`` cannot
    itself raise here and defeat the fallback.
    """
    try:
        return serialize_exception(error, serialization, serializer)[0]
    except Exception:
        fallback = Exception(f"{type(error).__name__}: {_safe_str(error)}")
        return serialize_exception(fallback, serialization, serializer)[0]


def _dropping_datasource_checkpoints(
    dbos: "DBOS", func: Callable[[], Any]
) -> Callable[[], Any]:
    """Wrap a workflow body to drop its datasource checkpoints once it returns or raises,
    on its own thread or loop; its step checkpoints then cover every transaction."""
    from . import _workflow_commands as commands

    if inspect.iscoroutinefunction(func):

        async def run_async() -> Any:
            ctx = assert_current_dbos_context()
            try:
                output = await func()
            except Exception:
                await commands.delete_completed_datasource_checkpoints_async(dbos, ctx)
                raise
            await commands.delete_completed_datasource_checkpoints_async(dbos, ctx)
            return output

        return run_async

    def run() -> Any:
        ctx = assert_current_dbos_context()
        try:
            output = func()
        except Exception:
            commands.delete_completed_datasource_checkpoints(dbos, ctx)
            raise
        commands.delete_completed_datasource_checkpoints(dbos, ctx)
        return output

    return run


def _get_wf_invoke_func(
    dbos: "DBOS",
    status: WorkflowStatusInternal,
    release_active: Callable[[], None] = lambda: None,
) -> Callable[[Callable[[], R]], R]:
    def persist(func: Callable[[], R]) -> R:
        def adopt_recorded_outcome(warning: str) -> R:
            # This execution no longer owns the workflow: "park" it and poll for
            # the outcome the owning execution records. Released first, so it
            # stops counting toward the local concurrency a re-dispatch needs.
            release_active()
            dbos.logger.warning(warning)
            return cast(
                R,
                _deferred_workflow_result(
                    dbos,
                    status["workflow_uuid"],
                    fail_if_missing=True,
                    shard_key=status["shard_key"],
                ),
            )

        def not_recorded_warning() -> str:
            return f"Workflow {status['workflow_uuid']} outcome was not recorded: the workflow is no longer owned by this execution. Waiting for the recorded outcome"

        if (
            status["status"] == WorkflowStatusString.ERROR.value
            or status["status"] == WorkflowStatusString.SUCCESS.value
        ):
            dbos.logger.debug(
                f"Workflow {status['workflow_uuid']} is already completed with status {status['status']}"
            )
            return cast(
                R,
                _deferred_workflow_result(
                    dbos,
                    status["workflow_uuid"],
                    fail_if_missing=True,
                    shard_key=status["shard_key"],
                ),
            )
        try:
            if inspect.iscoroutinefunction(func):
                output = dbos._background_event_loop.submit_coroutine(
                    cast(Coroutine[Any, Any, R], func())
                )
            else:
                output = func()

            serval, _serialization = serialize_value_as(
                output, status["serialization"], dbos._serializer
            )
        except DBOSWorkflowConflictIDError:
            # This execution lost ownership of the workflow.
            return adopt_recorded_outcome(
                f"Workflow {status['workflow_uuid']} is no longer owned by this execution. Waiting for the owner's recorded outcome"
            )
        except DBOSWorkflowSuspendedError:
            # The workflow is parked in the database; free this slot and exit.
            release_active()
            raise
        except DBOSWorkflowCancelledError:
            # The run observed its own cancellation. Park the execution.
            return adopt_recorded_outcome(
                f"Workflow {status['workflow_uuid']} was cancelled during execution. Waiting for the recorded outcome"
            )
        except Exception as error:
            error_str = _serialize_exception_for_persistence(
                error, status["serialization"], dbos._serializer
            )
            if not dbos._sys_db.update_workflow_outcome(
                status["workflow_uuid"],
                WorkflowStatusString.ERROR.value,
                error=error_str,
            ):
                # We couldn't update the workflow status: park the execution.
                return adopt_recorded_outcome(not_recorded_warning())
            raise
        if not dbos._sys_db.update_workflow_outcome(
            status["workflow_uuid"],
            WorkflowStatusString.SUCCESS.value,
            output=serval,
        ):
            # We couldn't update the workflow status: park the execution.
            return adopt_recorded_outcome(not_recorded_warning())
        return output

    return persist


QueueBucket = Optional[Tuple[str, Optional[str]]]


class ActiveWorkflowEntry:
    """One execution's registration; release is idempotent, so it can run both before a park and in a finally."""

    def __init__(
        self, active: "ActiveWorkflowById", key: str, bucket: QueueBucket
    ) -> None:
        self._active = active
        self._key = key
        self._bucket = bucket
        self._released = False

    def release(self) -> None:
        self._active._remove(self)


class _ReleaseOnExit(AbstractContextManager[None, Literal[False]]):
    """Releases the entries it registered on any exit, including an async cancellation."""

    def __init__(self, active: "ActiveWorkflowById") -> None:
        self._active = active
        self._lock = threading.Lock()
        self._closed = False
        self._entries: List[ActiveWorkflowEntry] = []

    def add(self, key: str) -> ActiveWorkflowEntry:
        entry = self._active.add(key)
        with self._lock:
            if not self._closed:
                self._entries.append(entry)
                return entry
        # Exited already: a cancelled async call's worker thread got here late.
        entry.release()
        return entry

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        with self._lock:
            self._closed = True
            entries, self._entries = self._entries, []
        for entry in entries:
            entry.release()
        return False


class ActiveWorkflowById:
    """Executions running in this process, by workflow ID.

    A refcount, not a lock: a workflow re-dispatched here (a resume of one still running)
    runs alongside the stale execution, which parks at its next write. A parked execution
    releases its entry first, or it would hold a worker slot the re-dispatch needs.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # One queue bucket (queue_name, queue_partition_key) per running execution of the ID.
        self._m: dict[str, List[QueueBucket]] = {}
        # Called with an ID once its last execution here ends.
        self.on_idle: Optional[Callable[[str], None]] = None

    def add(
        self,
        key: str,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> ActiveWorkflowEntry:
        bucket: QueueBucket = (
            (queue_name, queue_partition_key) if queue_name is not None else None
        )
        with self._lock:
            self._m.setdefault(key, []).append(bucket)
        return ActiveWorkflowEntry(self, key, bucket)

    def _remove(self, entry: ActiveWorkflowEntry) -> None:
        key = entry._key
        with self._lock:
            # Checked under the lock, so releases racing on two threads remove the bucket once.
            if entry._released:
                return
            entry._released = True
            # The entry's own bucket: a resumed workflow's executions can sit in different queues.
            buckets = self._m[key]
            buckets.remove(entry._bucket)
            idle = not buckets
            if idle:
                del self._m[key]
        if idle and self.on_idle is not None:
            self.on_idle(key)

    def is_active(self, key: str) -> bool:
        with self._lock:
            return key in self._m

    def activeList(self) -> List[str]:
        with self._lock:
            return list(self._m.keys())

    def count_for_queue(self, queue_name: str) -> int:
        """
        Count the number of active workflows associated with a given queue,
        across every partition of it.
        """
        with self._lock:
            return sum(
                1
                for buckets in self._m.values()
                for bucket in buckets
                if bucket is not None and bucket[0] == queue_name
            )

    def count_for_partition(
        self, queue_name: str, queue_partition_key: Optional[str]
    ) -> int:
        """
        Count the number of active workflows associated with one partition of a
        given queue.
        """
        target = (queue_name, queue_partition_key)
        with self._lock:
            return sum(
                1
                for buckets in self._m.values()
                for bucket in buckets
                if bucket == target
            )


def _check_required_roles_or_finalize_error(
    dbos: "DBOS",
    status: WorkflowStatusInternal,
    func: "Callable[..., Any]",
    fi: Optional[DBOSFuncInfo],
) -> Optional[str]:
    """Run the required-role check for a workflow about to execute.

    A required-role denial is terminal: the persisted auth context will never
    satisfy the check on a subsequent attempt. Finalize the row as ERROR instead
    of letting the exception escape and leave the workflow stuck PENDING (which,
    on the queue/recovery paths, would be redequeued forever). Only
    DBOSNotAuthorizedError is treated this way; any other (non-deterministic)
    error propagates without finalizing, so it remains retryable.
    """
    try:
        return check_required_roles(func, fi)
    except DBOSNotAuthorizedError as role_error:
        dbos._sys_db.update_workflow_outcome(
            status["workflow_uuid"],
            WorkflowStatusString.ERROR.value,
            error=_serialize_exception_for_persistence(
                role_error, status["serialization"], dbos._serializer
            ),
        )
        raise


def _capture_otel_context() -> "Optional[OtelContext]":
    """Capture the caller's OpenTelemetry context to re-attach on the executor thread.

    Returns None when tracing is off, so opentelemetry -- an optional dependency -- is
    never imported on the workflow execution path unless the user enabled OTLP.
    """
    if dbos_tracer.disable_otlp:
        return None
    from opentelemetry import context as otel_context

    return otel_context.get_current()


def _carrier_otel_context(
    carrier: Optional[dict[str, Any]], submitted_ctx: "Optional[OtelContext]"
) -> "Optional[OtelContext]":
    """Resolve the OpenTelemetry context a workflow's span should parent to.

    A carrier wins over the context captured at submit time, so the workflow lands on the
    same trace whether it runs inline, after a queue handoff, or on recovery. A carrier
    that cannot be read falls back to the submitted context rather than rooting a detached
    trace, and never fails the workflow. None leaves the ambient context in place.
    """
    if dbos_tracer.disable_otlp:
        return None
    if carrier is None:
        return submitted_ctx
    extracted = extract_trace_context(carrier)
    return extracted if extracted is not None else submitted_ctx


def _workflow_otel_context(
    status: WorkflowStatusInternal, submitted_ctx: "Optional[OtelContext]"
) -> "Optional[OtelContext]":
    """Resolve the parent context for a workflow whose status row is already built."""
    return _carrier_otel_context(
        otel_carrier_from_attributes(status.get("attributes")), submitted_ctx
    )


class _UseOtelContext(AbstractContextManager[None, Literal[False]]):
    """Make an OpenTelemetry context ambient for the duration of a workflow's execution.

    ThreadPoolExecutor.submit does not carry contextvars across threads, so a workflow
    started by DBOS.start_workflow would otherwise root a new trace instead of parenting
    to the span active at the call site. asyncio.create_task copies the context already.
    A None context is a no-op, leaving whatever is ambient in place.

    A class rather than a @contextmanager generator so it also satisfies Outcome.also.
    """

    def __init__(self, otel_ctx: "Optional[OtelContext]") -> None:
        self.otel_ctx = otel_ctx
        self.token: "Optional[Token[OtelContext]]" = None

    def __enter__(self) -> None:
        if self.otel_ctx is None:
            return
        from opentelemetry import context as otel_context

        self.token = otel_context.attach(self.otel_ctx)

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        if self.token is not None:
            from opentelemetry import context as otel_context

            otel_context.detach(self.token)
            self.token = None
        return False


def _is_own_recorded_cancellation(
    error: Exception, status: WorkflowStatusInternal
) -> bool:
    """Whether a run raised its own recorded cancellation, which it already logged as a
    warning when it parked; an awaited child's cancellation is a different workflow."""
    return (
        isinstance(error, DBOSAwaitedWorkflowCancelledError)
        and error.workflow_id == status["workflow_uuid"]
    )


def _execute_workflow_wthread(
    dbos: "DBOS",
    status: WorkflowStatusInternal,
    func: "Callable[P, R]",
    ctx: DBOSContext,
    args: tuple[Any],
    kwargs: dict[str, Any],
    otel_ctx: "Optional[OtelContext]" = None,
    entry: "Optional[ActiveWorkflowEntry]" = None,
) -> R:
    attributes: TracedAttributes = {
        "name": get_dbos_func_name(func),
        "operationType": "workflow",
        "queueName": status.get("queue_name"),
    }
    fi = get_func_info(func)
    with (
        _UseOtelContext(_workflow_otel_context(status, otel_ctx)),
        EnterDBOSWorkflow(attributes, ctx),
    ):
        rr: Optional[str] = _check_required_roles_or_finalize_error(
            dbos, status, func, fi
        )
        with DBOSAssumeRole(rr):
            entry = entry or dbos._active_workflows_set.add(
                status["workflow_uuid"],
                status.get("queue_name"),
                status.get("queue_partition_key"),
            )
            try:
                return Immediate[R](
                    _dropping_datasource_checkpoints(
                        dbos, functools.partial(func, *args, **kwargs)
                    )
                ).then(_get_wf_invoke_func(dbos, status, entry.release))()
            except Exception as e:
                # This path runs on the executor thread pool, not the event loop.
                if not _is_own_recorded_cancellation(e, status):
                    dbos.logger.error(
                        f"Exception encountered in background workflow:", exc_info=e
                    )
                raise
            finally:
                entry.release()


async def _execute_workflow_async(
    dbos: "DBOS",
    status: WorkflowStatusInternal,
    func: "Callable[P, Coroutine[Any, Any, R]]",
    ctx: DBOSContext,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    entry: "Optional[ActiveWorkflowEntry]" = None,
) -> R:
    attributes: TracedAttributes = {
        "name": get_dbos_func_name(func),
        "operationType": "workflow",
        "queueName": status.get("queue_name"),
    }
    fi = get_func_info(func)
    # No submitted context: asyncio.create_task already copied the caller's.
    with (
        _UseOtelContext(_workflow_otel_context(status, None)),
        EnterDBOSWorkflow(attributes, ctx),
    ):
        rr: Optional[str] = _check_required_roles_or_finalize_error(
            dbos, status, func, fi
        )
        with DBOSAssumeRole(rr):
            entry = entry or dbos._active_workflows_set.add(
                status["workflow_uuid"],
                status.get("queue_name"),
                status.get("queue_partition_key"),
            )
            try:
                result = Pending[R](
                    _dropping_datasource_checkpoints(
                        dbos, functools.partial(func, *args, **kwargs)
                    )
                ).then(_get_wf_invoke_func(dbos, status, entry.release))
                return await result()
            except Exception as e:
                if not _is_own_recorded_cancellation(e, status):
                    dbos.logger.error(
                        f"Exception encountered in asynchronous workflow:", exc_info=e
                    )
                raise
            finally:
                entry.release()


class _ObjectTarget(NamedTuple):
    """The durable object a dequeued workflow runs on, built only where it runs."""

    object_cls: Any
    object_name: str
    object_id: str


def _rebuild_object(
    dbos: "DBOS", status: WorkflowStatusInternal, target: _ObjectTarget, owner_xid: str
) -> Any:
    try:
        return target.object_cls.ref(target.object_id)
    except Exception as init_error:
        # A failing __init__ fails the workflow, rather than leaving it PENDING and holding its partition.
        dbos.logger.error(
            f"Workflow {status['workflow_uuid']}: could not rebuild durable object "
            f"'{target.object_name}' ('{target.object_id}'): {init_error}"
        )
        error_str = _serialize_exception_for_persistence(
            init_error, status["serialization"], dbos._serializer
        )
        dbos._sys_db.update_workflow_outcome(
            status["workflow_uuid"],
            WorkflowStatusString.ERROR.value,
            error=error_str,
            owner_xid=owner_xid,
        )
        raise


def _execute_dequeued_wthread(
    dbos: "DBOS",
    status: WorkflowStatusInternal,
    func: "Callable[P, R]",
    ctx: DBOSContext,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    otel_ctx: "Optional[OtelContext]",
    object_target: Optional[_ObjectTarget],
    entry: ActiveWorkflowEntry,
) -> R:
    try:
        # On the thread that runs the workflow, outside its context, as for a ref built by a direct caller.
        if object_target is not None:
            assert ctx.owner_xid is not None
            args = (_rebuild_object(dbos, status, object_target, ctx.owner_xid),) + args
        return _execute_workflow_wthread(
            dbos, status, func, ctx, args, kwargs, otel_ctx, entry=entry
        )
    finally:
        entry.release()


async def _execute_dequeued_async(
    dbos: "DBOS",
    status: WorkflowStatusInternal,
    func: "Callable[P, Coroutine[Any, Any, R]]",
    ctx: DBOSContext,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    object_target: Optional[_ObjectTarget],
    entry: ActiveWorkflowEntry,
) -> R:
    # On the event loop that runs the workflow, so clients __init__ creates belong to it.
    if object_target is not None:
        assert ctx.owner_xid is not None
        args = (_rebuild_object(dbos, status, object_target, ctx.owner_xid),) + args
    return await _execute_workflow_async(
        dbos, status, func, ctx, args, kwargs, entry=entry
    )


def execute_dequeued_workflow(
    dbos: "DBOS", status: WorkflowStatusInternal, owner_xid: str
) -> "WorkflowHandle[Any]":
    """Run a workflow the queue has just claimed, from its persisted status.

    owner_xid is the token the claim wrote, never re-read from the row: a later claim's token there is not ours.

    Deliberately skips _init_workflow: the claim already wrote everything it would
    (PENDING, executor, deadline, recovery_attempts) and this status was read back
    from that row, so re-upserting it only rewrites the columns it just read.
    """
    workflow_id = status["workflow_uuid"]
    if not workflow_id.strip():
        # Empty or whitespace workflow IDs are not allowed
        recovery_error = DBOSRecoveryError(
            workflow_id, "Cannot recover a workflow with an empty or whitespace-only ID"
        )
        error_str = _serialize_exception_for_persistence(
            recovery_error, status["serialization"], dbos._serializer
        )
        dbos._sys_db.update_workflow_outcome(
            workflow_id,
            WorkflowStatusString.ERROR.value,
            error=error_str,
            owner_xid=owner_xid,
        )
        raise recovery_error
    try:
        inputs: WorkflowInputs = deserialize_args(
            status["inputs"], status["serialization"], dbos._serializer
        )
    except Exception as deser_error:
        # Mark workflow as ERROR immediately instead of leaving it PENDING for infinite retry
        error_str = _serialize_exception_for_persistence(
            deser_error, status["serialization"], dbos._serializer
        )
        dbos._sys_db.update_workflow_outcome(
            workflow_id,
            WorkflowStatusString.ERROR.value,
            error=error_str,
            owner_xid=owner_xid,
        )
        raise
    wf_func = dbos._registry.workflow_info_map.get(status["name"], None)
    if not wf_func:
        raise DBOSWorkflowFunctionNotFoundError(
            workflow_id,
            f"{status['name']} is not a registered workflow function",
        )
    fi = get_func_info(wf_func)
    if fi is None:
        raise DBOSWorkflowFunctionNotFoundError(
            "<NONE>",
            f"{wf_func.__name__} is not a registered workflow function",
        )
    # The claim counted this dispatch; dead-letter the workflow if that exhausted its attempts.
    recovery_attempts = status["recovery_attempts"]
    if (
        status["status"]
        not in (WorkflowStatusString.SUCCESS.value, WorkflowStatusString.ERROR.value)
        and fi.max_recovery_attempts is not None
        and recovery_attempts is not None
        and recovery_attempts > fi.max_recovery_attempts + 1
    ):
        dbos._sys_db.dead_letter_workflows(
            [workflow_id], min_recovery_attempts=recovery_attempts
        )
        raise MaxRecoveryAttemptsExceededError(workflow_id, fi.max_recovery_attempts)
    # Type-coerce arguments whose type is lost to portable JSON serialization.
    using_portable_serialization = status[
        "serialization"
    ] == DBOSPortableJSON.name() or (
        status["serialization"] is None
        and dbos._serializer.name() == DBOSPortableJSON.name()
    )
    if using_portable_serialization and inputs is not None and fi.validate_args is None:
        inputs = coerce_portable_args_to_hints(wf_func, inputs)
    # Run argument validation if configured on the workflow
    if fi.validate_args is not None and inputs is not None:
        try:
            validated_args, validated_kwargs = fi.validate_args(
                inputs["args"], inputs["kwargs"]
            )
            inputs = {"args": validated_args, "kwargs": validated_kwargs}
        except Exception as val_error:
            error_str = _serialize_exception_for_persistence(
                val_error, status["serialization"], dbos._serializer
            )
            dbos._sys_db.update_workflow_outcome(
                workflow_id,
                WorkflowStatusString.ERROR.value,
                error=error_str,
                owner_xid=owner_xid,
            )
            raise
    # Restore authentication context from the saved workflow status
    recovered_user = status.get("authenticated_user")
    recovered_roles_str = status.get("authenticated_roles")
    recovered_roles = json.loads(recovered_roles_str) if recovered_roles_str else None

    object_target: Optional[_ObjectTarget] = None
    with DBOSContextSetAuth(recovered_user, recovered_roles):
        # A durable object method runs on the object its row names, rebuilt from the object's ID
        if status["object_name"] is not None:
            object_name = status["object_name"]
            object_cls = dbos._registry.durable_object_map.get(object_name)
            if object_cls is None or status["object_id"] is None:
                raise DBOSWorkflowFunctionNotFoundError(
                    workflow_id,
                    f"durable object '{object_name}' is not registered",
                )
            # Built where the workflow runs, never here: __init__ is user code and would stall this queue's dispatch.
            object_target = _ObjectTarget(object_cls, object_name, status["object_id"])
        # If this function belongs to a configured class, add that class instance as its first argument
        elif status["config_name"] is not None:
            config_name = status["config_name"]
            class_name = status["class_name"]
            iname = f"{class_name}/{config_name}"
            if iname not in dbos._registry.instance_info_map:
                raise DBOSWorkflowFunctionNotFoundError(
                    workflow_id,
                    f"configured class instance '{iname}' is not registered",
                )
            class_instance = dbos._registry.instance_info_map[iname]
            inputs["args"] = (class_instance,) + inputs["args"]
        # If this function is a class method, add that class object as its first argument
        elif status["class_name"] is not None:
            class_name = status["class_name"]
            if class_name not in dbos._registry.class_info_map:
                raise DBOSWorkflowFunctionNotFoundError(
                    workflow_id,
                    f"class '{class_name}' is not registered",
                )
            class_object = dbos._registry.class_info_map[class_name]
            if fi.func_type != DBOSFuncType.Static:
                inputs["args"] = (class_object,) + inputs["args"]

        # Restore the claimed row's ID and trace carrier onto the worker's ambient context.
        with (
            SetWorkflowID(workflow_id),
            SetEnqueueOptions(queue_partition_key=status.get("queue_partition_key")),
            (
                SetShardKey(shard_key)
                if (shard_key := status.get("shard_key")) is not None
                else nullcontext()
            ),
            restore_otel_carrier(
                otel_carrier_from_attributes(status.get("attributes"))
            ),
        ):
            # Only a PENDING row can own its outcome, so a row moved on since the claim would run for nothing.
            if status["status"] != WorkflowStatusString.PENDING.value:
                return WorkflowHandlePolling(
                    workflow_id, dbos, shard_key=status.get("shard_key")
                )

            # Same context start_workflow builds: create_start_workflow_child consumes the
            # ambient SetWorkflowID, so the run adopts the claimed row's ID.
            ctx = DBOSContext.create_start_workflow_child(get_local_dbos_context())
            ctx.owner_xid = owner_xid
            # The row is authoritative: a workflow enqueued under another serializer must replay under it.
            serialization_type = workflow_serialization_type(
                fi, object_target.object_cls if object_target is not None else None
            )
            if status["serialization"] == DBOSPortableJSON.name():
                serialization_type = WorkflowSerializationFormat.PORTABLE
            ctx.serialization_type = serialization_type
            ctx.workflow_deadline_epoch_ms = status["workflow_deadline_epoch_ms"]

            func = cast("Workflow[..., Any]", wf_func.__orig_func)  # type: ignore
            # Counted before the handoff: a poll made while it waits for a thread or the loop must see it.
            entry = dbos._active_workflows_set.add(
                workflow_id,
                status.get("queue_name"),
                status.get("queue_partition_key"),
            )
            if inspect.iscoroutinefunction(func):

                async def start_workflow_task() -> None:
                    task = asyncio.create_task(
                        _execute_dequeued_async(
                            dbos,
                            status,
                            func,
                            ctx,
                            inputs["args"],
                            inputs["kwargs"],
                            object_target,
                            entry,
                        )
                    )
                    # The loop keeps only weak references to tasks, and the dequeue path keeps no handle (#710).
                    dbos._workflow_tasks.add(task)
                    task.add_done_callback(dbos._workflow_tasks.discard)
                    task.add_done_callback(lambda _: entry.release())
                    # Nothing awaits this task, so mark its exception retrieved (#796).
                    task.add_done_callback(retrieve_future_exception)

                # Onto the event loop. Blocks only until the task is created, so a stopped loop surfaces here.
                try:
                    dbos._background_event_loop.submit_coroutine(start_workflow_task())
                except BaseException:
                    entry.release()
                    raise
                return WorkflowHandlePolling(workflow_id, dbos, shard_key=ctx.shard_key)
            else:
                # Onto the thread pool. A submit that cannot start a thread raises with the workflow
                # already queued for a live one, so the entry is kept until it runs.
                future = dbos._executor.submit(
                    cast(Callable[..., Any], _execute_dequeued_wthread),
                    dbos,
                    status,
                    func,
                    ctx,
                    inputs["args"],
                    inputs["kwargs"],
                    _capture_otel_context(),
                    object_target,
                    entry,
                )
                # Covers a future cancelled before it ran.
                future.add_done_callback(lambda _: entry.release())
                return WorkflowHandleFuture(
                    workflow_id, future, dbos, shard_key=ctx.shard_key
                )


def start_workflow(
    dbos: "DBOS",
    func: "Callable[P, Union[R, Coroutine[Any, Any, R]]]",
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    queue_name: Optional[str] = None,
    execute_workflow: bool = True,
) -> "WorkflowHandle[R]":

    # If the function has a class, add the class object as its first argument
    fself: Optional[object] = None
    if hasattr(func, "__self__"):
        fself = func.__self__
    if fself is not None:
        args = (fself,) + args

    fi = get_func_info(func)
    if fi is None:
        raise DBOSWorkflowFunctionNotFoundError(
            "<NONE>",
            f"{func.__name__} is not a registered workflow function",
        )
    serialization_type = workflow_serialization_type(fi, object_class(fi, args))

    func = cast("Workflow[P, R]", func.__orig_func)  # type: ignore

    inputs: WorkflowInputs = {
        "args": args,
        "kwargs": kwargs,
    }

    start_options = get_workflow_start_options()
    _validate_enqueue_only_options(start_options, queue_name)
    duplication_policy = _resolve_duplication_policy(start_options, queue_name)
    new_wf_ctx = DBOSContext.create_start_workflow_child(get_local_dbos_context())
    workflow_timeout_ms, workflow_deadline_epoch_ms = _get_timeout_deadline(
        new_wf_ctx, queue_name
    )
    workflow_timeout_ms = new_wf_ctx.start_options.workflow_timeout_ms
    enqueue_options = _enqueue_options_internal(new_wf_ctx.start_options)
    new_child_workflow_id = new_wf_ctx.id_assigned_for_next_workflow

    object_name, object_id = get_object_identity(fi, args)
    child_start_time = int(time.time() * 1000)
    if new_wf_ctx.has_parent():
        recorded_result = dbos._sys_db.check_operation_execution(
            new_wf_ctx.parent_workflow_id,
            new_wf_ctx.parent_workflow_fid,
            get_dbos_func_name(func),
        )
        if recorded_result and recorded_result["error"]:
            e: Exception = deserialize_exception(
                recorded_result["error"],
                recorded_result["serialization"],
                dbos._sys_db.serializer,
            )
            raise e
        elif recorded_result and recorded_result["child_workflow_id"]:
            return WorkflowHandlePolling(
                recorded_result["child_workflow_id"],
                dbos,
                shard_key=recorded_result["child_shard_key"] or new_wf_ctx.shard_key,
            )

    status, should_execute, attached_workflow_id = _init_workflow(
        dbos,
        new_wf_ctx,
        inputs=inputs,
        wf_name=get_dbos_func_name(func),
        class_name=get_dbos_class_name(fi, func, args),
        config_name=get_config_name(fi, func, args),
        object_name=object_name,
        object_id=object_id,
        queue=queue_name,
        workflow_timeout_ms=workflow_timeout_ms,
        workflow_deadline_epoch_ms=workflow_deadline_epoch_ms,
        enqueue_options=enqueue_options,
        serialization_type=serialization_type,
        child_workflow_id=new_child_workflow_id,
        child_start_time_ms=child_start_time,
        duplication_policy=duplication_policy,
        workflow_id_reuse_policy=new_wf_ctx.workflow_id_reuse_policy,
    )
    if attached_workflow_id is not None:
        # Attached to the workflow already holding this deduplication ID (already
        # recorded as this caller's child), then polled like any other handle.
        new_child_workflow_id = attached_workflow_id

    if status["serialization"] == DBOSPortableJSON.name():
        serialization_type = WorkflowSerializationFormat.PORTABLE
    new_wf_ctx.serialization_type = serialization_type

    wf_status = status["status"]
    if (
        not execute_workflow
        or not should_execute
        or wf_status == WorkflowStatusString.ERROR.value
        or wf_status == WorkflowStatusString.SUCCESS.value
    ):
        return WorkflowHandlePolling(
            new_child_workflow_id, dbos, shard_key=new_wf_ctx.shard_key
        )

    # Captured on the caller's thread, re-attached inside the executor thread.
    future = dbos._executor.submit(
        cast(Callable[..., R], _execute_workflow_wthread),
        dbos,
        status,
        func,
        new_wf_ctx,
        args,
        kwargs,
        _capture_otel_context(),
    )
    return WorkflowHandleFuture(
        new_child_workflow_id, future, dbos, shard_key=new_wf_ctx.shard_key
    )


async def start_workflow_async(
    dbos: "DBOS",
    new_wf_ctx: DBOSContext,
    func: "Callable[P, Coroutine[Any, Any, R]]",
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    queue_name: Optional[str] = None,
    execute_workflow: bool = True,
) -> "WorkflowHandleAsync[R]":
    # If the function has a class, add the class object as its first argument
    fself: Optional[object] = None
    if hasattr(func, "__self__"):
        fself = func.__self__
    if fself is not None:
        args = (fself,) + args

    fi = get_func_info(func)
    if fi is None:
        raise DBOSWorkflowFunctionNotFoundError(
            "<NONE>",
            f"{func.__name__} is not a registered workflow function",
        )
    serialization_type = workflow_serialization_type(fi, object_class(fi, args))

    func = cast("Workflow[P, R]", func.__orig_func)  # type: ignore

    inputs: WorkflowInputs = {
        "args": args,
        "kwargs": kwargs,
    }

    _validate_enqueue_only_options(new_wf_ctx.start_options, queue_name)
    duplication_policy = _resolve_duplication_policy(
        new_wf_ctx.start_options, queue_name
    )
    workflow_timeout_ms, workflow_deadline_epoch_ms = _get_timeout_deadline(
        new_wf_ctx, queue_name
    )
    enqueue_options = _enqueue_options_internal(new_wf_ctx.start_options)
    new_child_workflow_id = new_wf_ctx.id_assigned_for_next_workflow

    object_name, object_id = get_object_identity(fi, args)
    child_start_time = int(time.time() * 1000)
    if new_wf_ctx.has_parent():
        recorded_result = await asyncio.to_thread(
            dbos._sys_db.check_operation_execution,
            new_wf_ctx.parent_workflow_id,
            new_wf_ctx.parent_workflow_fid,
            get_dbos_func_name(func),
        )
        if recorded_result and recorded_result["error"]:
            e: Exception = deserialize_exception(
                recorded_result["error"],
                recorded_result["serialization"],
                dbos._sys_db.serializer,
            )
            raise e
        elif recorded_result and recorded_result["child_workflow_id"]:
            return WorkflowHandleAsyncPolling(
                recorded_result["child_workflow_id"],
                dbos,
                shard_key=recorded_result["child_shard_key"] or new_wf_ctx.shard_key,
            )

    status, should_execute, attached_workflow_id = await asyncio.to_thread(
        _init_workflow,
        dbos,
        new_wf_ctx,
        inputs=inputs,
        wf_name=get_dbos_func_name(func),
        class_name=get_dbos_class_name(fi, func, args),
        config_name=get_config_name(fi, func, args),
        object_name=object_name,
        object_id=object_id,
        queue=queue_name,
        workflow_timeout_ms=workflow_timeout_ms,
        workflow_deadline_epoch_ms=workflow_deadline_epoch_ms,
        enqueue_options=enqueue_options,
        serialization_type=serialization_type,
        child_workflow_id=new_child_workflow_id,
        child_start_time_ms=child_start_time,
        duplication_policy=duplication_policy,
        workflow_id_reuse_policy=new_wf_ctx.workflow_id_reuse_policy,
    )
    if attached_workflow_id is not None:
        # Attached to the workflow already holding this deduplication ID (already
        # recorded as this caller's child), then polled like any other handle.
        new_child_workflow_id = attached_workflow_id

    if status["serialization"] == DBOSPortableJSON.name():
        serialization_type = WorkflowSerializationFormat.PORTABLE
    new_wf_ctx.serialization_type = serialization_type

    wf_status = status["status"]

    if (
        not execute_workflow
        or not should_execute
        or wf_status == WorkflowStatusString.ERROR.value
        or wf_status == WorkflowStatusString.SUCCESS.value
    ):
        return WorkflowHandleAsyncPolling(
            new_child_workflow_id, dbos, shard_key=new_wf_ctx.shard_key
        )

    coro = _execute_workflow_async(dbos, status, func, new_wf_ctx, args, kwargs)
    inner_task = asyncio.create_task(coro)
    # Hold a strong reference to the workflow task until it completes: the
    # event loop only keeps weak references to tasks, and callers (notably
    # execute_dequeued_workflow on the dequeue path) may discard the returned
    # handle. Without this, a cyclic GC pass can destroy the pending task
    # mid-execution, killing the workflow with GeneratorExit (#710).
    dbos._workflow_tasks.add(inner_task)
    inner_task.add_done_callback(dbos._workflow_tasks.discard)
    # Shield the workflow task from cancellation
    task = asyncio.shield(inner_task)
    # Nothing awaits this future when dequeue/recovery callers discard the handle (#796)
    task.add_done_callback(retrieve_future_exception)
    return WorkflowHandleAsyncTask(
        new_child_workflow_id, task, dbos, shard_key=new_wf_ctx.shard_key
    )


def _build_enqueue_with_options(
    dbos: "DBOS",
    new_wf_ctx: DBOSContext,
    options: "EnqueueOptions",
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> tuple[WorkflowStatusInternal, "EnqueueOptions"]:
    """Build (without persisting) the ENQUEUED row described by these options, and return it with the resolved options.

    The options are authoritative; anything they leave unset falls back to the
    ambient DBOS context (SetWorkflowID, SetEnqueueOptions, SetWorkflowTimeout,
    SetWorkflowAttributes, PropagateOtelContext), so this behaves like every
    other enqueue from inside an application. The one deliberate exception is
    app_version, which stays unset unless asked for: the target workflow may
    belong to another executor, so stamping the caller's version would strand
    the row. Unset routes it to the latest registered version instead, which
    callers targeting another binary must account for.
    """
    # An option set to None counts as unset, matching validate_enqueue_options and
    # build_enqueue_status, so a dict built from config cannot defeat the fallbacks.
    resolved = copy.copy(options)
    if resolved.get("workflow_id") is None and new_wf_ctx.id_assigned_for_next_workflow:
        resolved["workflow_id"] = new_wf_ctx.id_assigned_for_next_workflow
        # The ambient policy belongs to the ambient ID, so it applies only when that ID does.
        if (
            resolved.get("workflow_id_reuse_policy") is None
            and new_wf_ctx.workflow_id_reuse_policy is not None
        ):
            resolved["workflow_id_reuse_policy"] = new_wf_ctx.workflow_id_reuse_policy
    if resolved.get("shard_key") is None and new_wf_ctx.shard_key is not None:
        resolved["shard_key"] = new_wf_ctx.shard_key
    # A derived default ID was made for the context's key; the options may name another.
    if (
        new_wf_ctx.derived_from is not None
        and resolved.get("workflow_id") == new_wf_ctx.id_assigned_for_next_workflow
    ):
        resolved["workflow_id"] = child_workflow_id(
            *new_wf_ctx.derived_from, resolved.get("shard_key")
        )
    start_options = new_wf_ctx.start_options
    if (
        resolved.get("deduplication_id") is None
        and start_options.deduplication_id is not None
    ):
        resolved["deduplication_id"] = start_options.deduplication_id
    if (
        resolved.get("duplication_policy") is None
        and start_options.duplication_policy is not None
    ):
        resolved["duplication_policy"] = start_options.duplication_policy
    if resolved.get("priority") is None and start_options.priority is not None:
        resolved["priority"] = start_options.priority
    if resolved.get("app_version") is None and start_options.app_version is not None:
        resolved["app_version"] = start_options.app_version
    if (
        resolved.get("queue_partition_key") is None
        and start_options.queue_partition_key is not None
    ):
        resolved["queue_partition_key"] = start_options.queue_partition_key
    if (
        resolved.get("authenticated_user") is None
        and new_wf_ctx.authenticated_user is not None
    ):
        resolved["authenticated_user"] = new_wf_ctx.authenticated_user
    if (
        resolved.get("authenticated_roles") is None
        and new_wf_ctx.authenticated_roles is not None
    ):
        resolved["authenticated_roles"] = new_wf_ctx.authenticated_roles
    _, status = build_enqueue_status(resolved, dbos._serializer, args, kwargs)

    if status["application_name"] is None:
        # No explicit target, so this application owns it.
        status["application_name"] = GlobalParams.app_name
    status["app_id"] = new_wf_ctx.app_id
    status["parent_workflow_id"] = (
        new_wf_ctx.parent_workflow_id if new_wf_ctx.has_parent() else None
    )
    if resolved.get("workflow_timeout") is None:
        # Inherit an explicit SetWorkflowTimeout, else the parent's propagated deadline.
        status["workflow_timeout_ms"], status["workflow_deadline_epoch_ms"] = (
            _get_timeout_deadline(new_wf_ctx, resolved["queue_name"])
        )
    if (
        resolved.get("delay_seconds") is None
        and start_options.delay_until_epoch_ms is not None
    ):
        status["delay_until_epoch_ms"] = start_options.delay_until_epoch_ms
        status["status"] = WorkflowStatusString.DELAYED.value
    ambient_attributes = _attributes_with_otel_carrier(new_wf_ctx)
    if ambient_attributes is not None:
        # Merge rather than replace: ambient attributes survive, but options win per
        # key, including the otel carrier an ambient PropagateOtelContext set.
        status["attributes"] = {**ambient_attributes, **(status["attributes"] or {})}
    return status, resolved


def _check_recorded_enqueue(
    dbos: "DBOS", new_wf_ctx: DBOSContext, wf_name: str
) -> Optional[Tuple[str, Optional[str]]]:
    """Return the child ID and key this enqueue already recorded, or None if it is new.

    Raises the recorded error if the original call failed. Runs before the row is
    built so a replay re-validates and re-serializes nothing it already checkpointed.
    """
    if not new_wf_ctx.has_parent():
        return None
    recorded_result = dbos._sys_db.check_operation_execution(
        new_wf_ctx.parent_workflow_id,
        new_wf_ctx.parent_workflow_fid,
        wf_name,
    )
    if recorded_result and recorded_result["error"]:
        e: Exception = deserialize_exception(
            recorded_result["error"],
            recorded_result["serialization"],
            dbos._sys_db.serializer,
        )
        raise e
    elif recorded_result and recorded_result["child_workflow_id"]:
        return recorded_result["child_workflow_id"], recorded_result["child_shard_key"]
    return None


def _deduplicated_workflow_id(
    dbos: "DBOS", status: WorkflowStatusInternal
) -> Optional[str]:
    """The workflow already holding this row's deduplication ID, or None if it is unheld.

    None means the holder released the ID between the insert that collided and this
    lookup (it completed or was cancelled), so the caller may retry its insert.
    """
    queue_name, dedup_id = status["queue_name"], status["deduplication_id"]
    assert queue_name is not None and dedup_id is not None
    return dbos._sys_db.get_deduplicated_workflow(queue_name, dedup_id)


def _persist_enqueue_with_options(
    dbos: "DBOS",
    new_wf_ctx: DBOSContext,
    status: WorkflowStatusInternal,
    options: "EnqueueOptions",
) -> str:
    """Persist the enqueue, recording it as a child of the calling workflow.

    Under duplication_policy 'return-existing', returns the ID of the workflow that
    already holds this deduplication ID instead of enqueueing a new one.
    """
    wf_name = status["name"]
    workflow_id = status["workflow_uuid"]
    child_start_time = int(time.time() * 1000)
    duplication_policy = options.get("duplication_policy")
    reuse_policy = options.get("workflow_id_reuse_policy")
    # Generated once, so a retried insert recognizes a row it already committed.
    creator_xid = str(uuid.uuid4())
    while True:
        try:
            if new_wf_ctx.has_parent():
                dbos._sys_db.init_child_workflow(
                    status,
                    creator_xid=creator_xid,
                    parent_workflow_id=new_wf_ctx.parent_workflow_id,
                    parent_function_id=new_wf_ctx.parent_workflow_fid,
                    function_name=wf_name,
                    started_at_epoch_ms=child_start_time,
                    reuse_policy=reuse_policy,
                )
            else:
                dbos._sys_db.init_workflow(
                    status,
                    creator_xid=creator_xid,
                    reuse_policy=reuse_policy,
                )
            break
        except (DBOSQueueDeduplicatedError, DBOSWorkflowIDInUseError) as e:
            if isinstance(e, DBOSQueueDeduplicatedError) and (
                duplication_policy == "return-existing"
            ):
                existing_id = _deduplicated_workflow_id(dbos, status)
                if existing_id is not None:
                    if new_wf_ctx.has_parent():
                        # Attached: record the holder as the parent's child, not the error.
                        dbos._sys_db.record_operation_result(
                            {
                                "workflow_uuid": new_wf_ctx.parent_workflow_id,
                                "function_id": new_wf_ctx.parent_workflow_fid,
                                "function_name": wf_name,
                                "output": None,
                                "error": None,
                                "serialization": None,
                                "started_at_epoch_ms": child_start_time,
                                "child_workflow_id": existing_id,
                            }
                        )
                    workflow_id = existing_id
                    break
                continue
            # A step result, so the default format: replay must rebuild the exact type a caller catches.
            sererr, serialization = serialize_exception(e, None, dbos._serializer)
            if new_wf_ctx.has_parent():
                result: OperationResultInternal = {
                    "workflow_uuid": new_wf_ctx.parent_workflow_id,
                    "function_id": new_wf_ctx.parent_workflow_fid,
                    "function_name": wf_name,
                    "output": None,
                    "error": sererr,
                    "serialization": serialization,
                    "started_at_epoch_ms": child_start_time,
                    "child_workflow_id": None,
                }
                dbos._sys_db.record_operation_result(result)
            raise

    return workflow_id


def enqueue_workflow_with_options(
    dbos: "DBOS",
    options: "EnqueueOptions",
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> "WorkflowHandle[Any]":
    new_wf_ctx = DBOSContext.create_start_workflow_child(get_local_dbos_context())
    recorded = _check_recorded_enqueue(dbos, new_wf_ctx, options["workflow_name"])
    if recorded is not None:
        child_id, child_key = recorded
        return WorkflowHandlePolling(
            child_id,
            dbos,
            shard_key=child_key or options.get("shard_key") or new_wf_ctx.shard_key,
        )
    status, resolved = _build_enqueue_with_options(
        dbos, new_wf_ctx, options, args, kwargs
    )
    workflow_id = _persist_enqueue_with_options(dbos, new_wf_ctx, status, resolved)
    return WorkflowHandlePolling(workflow_id, dbos, shard_key=status["shard_key"])


async def enqueue_workflow_with_options_async(
    dbos: "DBOS",
    new_wf_ctx: DBOSContext,
    options: "EnqueueOptions",
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> "WorkflowHandleAsync[Any]":
    recorded = await asyncio.to_thread(
        _check_recorded_enqueue, dbos, new_wf_ctx, options["workflow_name"]
    )
    if recorded is not None:
        child_id, child_key = recorded
        return WorkflowHandleAsyncPolling(
            child_id,
            dbos,
            shard_key=child_key or options.get("shard_key") or new_wf_ctx.shard_key,
        )
    status, resolved = _build_enqueue_with_options(
        dbos, new_wf_ctx, options, args, kwargs
    )
    workflow_id = await asyncio.to_thread(
        _persist_enqueue_with_options, dbos, new_wf_ctx, status, resolved
    )
    return WorkflowHandleAsyncPolling(workflow_id, dbos, shard_key=status["shard_key"])


if sys.version_info < (3, 12):

    def _mark_coroutine(func: Callable[P, R]) -> Callable[P, R]:
        @wraps(func)
        async def async_wrapper(*args: Any, **kwargs: Any) -> R:
            return await func(*args, **kwargs)  # type: ignore

        return async_wrapper  # type: ignore

else:

    def _mark_coroutine(func: Callable[P, R]) -> Callable[P, R]:
        inspect.markcoroutinefunction(func)

        @wraps(func)
        async def async_wrapper(*args: Any, **kwargs: Any) -> R:
            return await func(*args, **kwargs)  # type: ignore

        return async_wrapper  # type: ignore


def workflow_wrapper(
    dbosreg: "DBOSRegistry",
    func: Callable[P, R],
    max_recovery_attempts: Optional[int] = DEFAULT_MAX_RECOVERY_ATTEMPTS,
    *,
    serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    validate_args: Optional["ValidateArgsCallable"] = None,
    auto_upgrade: Optional[bool] = None,
) -> Callable[P, R]:
    func.__orig_func = func  # type: ignore

    fi = get_or_create_func_info(func)
    fi.max_recovery_attempts = max_recovery_attempts
    fi.auto_upgrade = auto_upgrade
    fi.serialization_type = serialization_type
    fi.validate_args = validate_args

    @wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> R:
        fi = get_func_info(func)
        assert fi is not None
        if dbosreg.dbos is None:
            raise DBOSException(
                f"Function {get_dbos_func_name(func)} invoked before DBOS initialized"
            )
        dbos = dbosreg.dbos

        rr: Optional[str] = check_required_roles(func, fi)
        attributes: TracedAttributes = {
            "name": get_dbos_func_name(func),
            "operationType": "workflow",
        }
        inputs: WorkflowInputs = {
            "args": args,
            "kwargs": kwargs,
        }
        cctx = get_local_dbos_context()
        newwfctx = DBOSContext.create_start_workflow_child(cctx)
        # Freeze the child id before to_thread dispatch: a concurrent end_workflow() on shutdown could blank newwfctx.workflow_id mid-registration.
        child_wfid = newwfctx.id_assigned_for_next_workflow
        reuse_policy = newwfctx.workflow_id_reuse_policy
        parent_wfid = newwfctx.parent_workflow_id
        parent_fid = newwfctx.parent_workflow_fid
        resctx: Optional[DBOSContext] = None
        # Captured now: check_and_init runs inside the child's context, where the parent's token is not ambient.
        parent_owner_xid: Optional[str] = None
        parent_shard_key: Optional[str] = None
        if cctx is not None and cctx.is_workflow():
            resctx = cctx.snapshot_step_ctx(reserve_sleep_id=False)
            parent_owner_xid = current_owner_xid(parent_wfid, cctx)
            parent_shard_key = cctx.shard_key
        workflow_timeout_ms, workflow_deadline_epoch_ms = _get_timeout_deadline(
            newwfctx, queue=None
        )

        wfOutcome = Outcome[R].make(
            _dropping_datasource_checkpoints(
                dbos, functools.partial(func, *args, **kwargs)
            )
        )

        workflow_id = None
        child_shard_key: Optional[str] = newwfctx.shard_key
        # Holds the initialized status so the invoke step can be built once the workflow is cleared to execute.
        init_status: dict[str, WorkflowStatusInternal] = {}
        # Hoisted out of record_get_result: Pending.then invokes it only after awaiting the body.
        get_result_start_time = int(time.time() * 1000)

        def check_and_init() -> Union[NoResult, "DeferredResult[R]", R]:
            """Initialize the workflow row, returning a deferred wait for an existing workflow's result to skip re-running its body, or NoResult to run it."""
            # The parent's key, like its token, is not ambient in the child's context.
            with bind_shard_keys(
                {parent_wfid: parent_shard_key} if parent_wfid else {}
            ):
                return _check_and_init()

        def _check_and_init() -> Union[NoResult, "DeferredResult[R]", R]:
            nonlocal workflow_id, child_shard_key
            workflow_id = child_wfid

            child_start_time = int(time.time() * 1000)
            if parent_wfid:
                # The ambient context is the child's, so name the parent's key outright.
                r = dbos._sys_db.check_operation_execution(
                    parent_wfid,
                    parent_fid,
                    get_dbos_func_name(func),
                    owner_key=parent_shard_key,
                )
                if r and r["error"]:
                    raise deserialize_exception(
                        r["error"], r["serialization"], dbos._sys_db.serializer
                    )
                elif r and r["child_workflow_id"]:
                    return _deferred_workflow_result(
                        dbos,
                        r["child_workflow_id"],
                        shard_key=r["child_shard_key"] or newwfctx.shard_key,
                    )

            object_name, object_id = get_object_identity(fi, args)
            status, should_execute, _ = _init_workflow(
                dbos,
                newwfctx,
                inputs=inputs,
                wf_name=get_dbos_func_name(func),
                class_name=get_dbos_class_name(fi, func, args),
                config_name=get_config_name(fi, func, args),
                object_name=object_name,
                object_id=object_id,
                queue=None,
                workflow_timeout_ms=workflow_timeout_ms,
                workflow_deadline_epoch_ms=workflow_deadline_epoch_ms,
                enqueue_options=None,
                serialization_type=workflow_serialization_type(
                    fi, object_class(fi, args)
                ),
                child_workflow_id=child_wfid,
                child_start_time_ms=child_start_time,
                workflow_id_reuse_policy=reuse_policy,
                parent_owner_xid=parent_owner_xid,
                parent_shard_key=parent_shard_key,
            )

            child_shard_key = status["shard_key"]
            # The body writes events, streams, and messages in this format; without it a directly
            # invoked workflow would write them under the default while its own row says otherwise.
            serialization_type = workflow_serialization_type(fi, object_class(fi, args))
            # The row is authoritative: a workflow enqueued under another serializer must replay under it.
            if status["serialization"] == DBOSPortableJSON.name():
                serialization_type = WorkflowSerializationFormat.PORTABLE
            newwfctx.serialization_type = serialization_type

            # TODO: maybe modify the parameters if they've been changed by `_init_workflow`
            dbos.logger.debug(
                f"Running workflow, id: {child_wfid}, name: {get_dbos_func_name(func)}"
            )

            if should_execute:
                init_status["status"] = status
                return NoResult()
            # Already completed or running elsewhere: wait for its result instead of re-running the body.
            dbos.logger.debug(
                f"Workflow {status['workflow_uuid']} already run with status {status['status']}"
            )
            return _deferred_workflow_result(
                dbos, status["workflow_uuid"], shard_key=status["shard_key"]
            )

        active = _ReleaseOnExit(dbos._active_workflows_set)

        def get_wf_invoke() -> Callable[[Callable[[], R]], R]:
            status = init_status["status"]
            entry = active.add(status["workflow_uuid"])
            return _get_wf_invoke_func(dbos, status, entry.release)

        def record_get_result(func: Callable[[], R]) -> R:
            """
            If a child workflow is invoked synchronously, this records the implicit "getResult" where the
            parent retrieves the child's output. It executes in the CALLER'S context, not the workflow's.
            """
            try:
                r = func()
            except DBOSWorkflowSuspendedError:
                # The child parked itself in the database. Wait for its outcome, as
                # handle.get_result() does, instead of letting the error strand the parent.
                return cast(R, await_suspended_child())
            except Exception as e:
                record_child_outcome(None, e)
                raise
            record_child_outcome(r, None)
            return r

        def await_suspended_child() -> DeferredResult[Any]:
            assert workflow_id is not None
            deferred = _deferred_workflow_result(
                dbos, workflow_id, shard_key=child_shard_key
            )

            def wait() -> Any:
                try:
                    r = deferred.resolve()
                except Exception as e:
                    record_child_outcome(None, e)
                    raise
                record_child_outcome(r, None)
                return r

            async def wait_async() -> Any:
                try:
                    r = await deferred.resolve_async()
                except Exception as e:
                    await asyncio.to_thread(record_child_outcome, None, e)
                    raise
                await asyncio.to_thread(record_child_outcome, r, None)
                return r

            return DeferredResult(wait, wait_async)

        def record_child_outcome(r: Any, e: Optional[Exception]) -> None:
            if e is not None:
                serialized_r = None
                serialized_e, serialization = serialize_exception(
                    e, None, dbos._serializer
                )
            else:
                serialized_e = None
                serialized_r, serialization = serialize_value(r, None, dbos._serializer)
            assert workflow_id is not None
            with bind_shard_keys({workflow_id: child_shard_key}):
                dbos._sys_db.record_get_result(
                    workflow_id,
                    serialized_r,
                    serialized_e,
                    serialization,
                    resctx,
                    started_at_epoch_ms=get_result_start_time,
                )

        outcome = (
            wfOutcome.wrap(get_wf_invoke, dbos=dbos)
            .intercept(check_and_init, dbos=dbos)
            .also(active)
            .also(DBOSAssumeRole(rr))
            .also(EnterDBOSWorkflow(attributes, newwfctx))
            # Outside EnterDBOSWorkflow so the span starts under the carrier; inside record_get_result (caller's trace).
            .also(
                _UseOtelContext(
                    _carrier_otel_context(newwfctx.start_options.otel_carrier, None)
                )
            )
            .then(record_get_result, dbos=dbos)
        )
        return outcome()  # type: ignore

    return _mark_coroutine(wrapper) if inspect.iscoroutinefunction(func) else wrapper


def decorate_workflow(
    reg: "DBOSRegistry",
    name: Optional[str],
    max_recovery_attempts: Optional[int],
    *,
    serialization_type: Optional[WorkflowSerializationFormat] = None,
    validate_args: Optional["ValidateArgsCallable"] = None,
    auto_upgrade: Optional[bool] = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    if serialization_type is None:
        serialization_type = WorkflowSerializationFormat.DEFAULT

    def _workflow_decorator(func: Callable[P, R]) -> Callable[P, R]:
        resolved_validate_args = validate_args
        # If pydantic_args_validator sentinel is passed, build a real validator
        # from the function's type hints at decoration time
        if resolved_validate_args is not None:
            from ._validation import pydantic_args_validator

            if resolved_validate_args is pydantic_args_validator:
                from ._validation import make_pydantic_args_validator

                resolved_validate_args = make_pydantic_args_validator(func)
        wrapped_func = workflow_wrapper(
            reg,
            func,
            max_recovery_attempts,
            serialization_type=serialization_type,
            validate_args=resolved_validate_args,
            auto_upgrade=auto_upgrade,
        )
        func_name = name if name is not None else func.__qualname__
        set_dbos_func_name(func, func_name)
        set_dbos_func_name(wrapped_func, func_name)
        reg.register_wf_function(func_name, wrapped_func)
        return wrapped_func

    return _workflow_decorator


_PREEMPTIBLE_POLL_INTERVAL_SEC = 1.0


class _CancellationWatcher:
    """Watches, for one event loop, the workflows of all in-flight preemptible
    steps with one status query per shard key per interval."""

    def __init__(self, dbos: "DBOS") -> None:
        self._dbos = dbos
        # Keyed by shard key too: on a sharded database a workflow ID is unique only within its key.
        self._waiters: dict[tuple[str, Optional[str]], set["asyncio.Future[None]"]] = {}
        self._poller: Optional["asyncio.Task[None]"] = None

    def register(
        self, workflow_id: str, shard_key: Optional[str]
    ) -> "asyncio.Future[None]":
        """Return a future resolved once the workflow is observed CANCELLED."""
        waiter: "asyncio.Future[None]" = asyncio.get_running_loop().create_future()
        self._waiters.setdefault((workflow_id, shard_key), set()).add(waiter)
        if self._poller is None or self._poller.done():
            # An empty context, so the poller doesn't run as part of the registering step.
            self._poller = contextvars.Context().run(asyncio.create_task, self._poll())
            self._poller.add_done_callback(self._poller_done)
        return waiter

    def unregister(
        self,
        workflow_id: str,
        shard_key: Optional[str],
        waiter: "asyncio.Future[None]",
    ) -> None:
        waiter.cancel()
        waiters = self._waiters.get((workflow_id, shard_key))
        if waiters is not None:
            waiters.discard(waiter)
            if not waiters:
                del self._waiters[(workflow_id, shard_key)]

    def _poller_done(self, task: "asyncio.Task[None]") -> None:
        # A finished task references its loop, so keeping it would pin closed loops.
        if self._poller is task:
            self._poller = None

    async def _poll(self) -> None:
        while self._waiters:
            await asyncio.sleep(_PREEMPTIBLE_POLL_INTERVAL_SEC)
            # Snapshot first: a read may only cancel steps already running when it began,
            # or a stale CANCELLED could cancel the step of a since-resumed workflow.
            snapshot = {wf: set(ws) for wf, ws in self._waiters.items()}
            if not snapshot:
                return
            try:
                cancelled = await asyncio.to_thread(
                    self._read_cancelled, list(snapshot)
                )
            except Exception as e:
                self._dbos.logger.warning(
                    f"Error polling status for preemptible steps: {e}"
                )
                continue
            for workflow in cancelled:
                for waiter in snapshot.get(workflow, ()):
                    if not waiter.done():
                        waiter.set_result(None)

    def _read_cancelled(
        self, workflows: List[Tuple[str, Optional[str]]]
    ) -> set[Tuple[str, Optional[str]]]:
        """One read per shard key, each under its key's binding, so one key's failure
        doesn't hide another key's cancellations."""
        by_key: dict[Optional[str], List[str]] = {}
        for workflow_id, shard_key in workflows:
            by_key.setdefault(shard_key, []).append(workflow_id)
        cancelled: set[Tuple[str, Optional[str]]] = set()
        for shard_key, workflow_ids in by_key.items():
            try:
                with bind_shard_keys({wfid: shard_key for wfid in workflow_ids}):
                    found = self._dbos._sys_db.get_cancelled_workflow_ids(workflow_ids)
            except Exception as e:
                self._dbos.logger.warning(
                    f"Error polling status for preemptible steps: {e}"
                )
                continue
            cancelled.update((wfid, shard_key) for wfid in found)
        return cancelled


def _cancellation_watcher(dbos: "DBOS") -> _CancellationWatcher:
    loop = asyncio.get_running_loop()
    watcher = dbos._cancellation_watchers.get(loop)
    if watcher is None:
        watcher = _CancellationWatcher(dbos)
        dbos._cancellation_watchers[loop] = watcher
    return watcher


async def _supervise_step(
    dbos: "DBOS",
    workflow_id: str,
    func: Callable[..., Coroutine[Any, Any, R]],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    step_name: str,
    preemptible: bool,
    timeout_seconds: Optional[float],
    shard_key: Optional[str],
) -> R:
    """Run an async step under the watchdogs its options ask for, deciding in
    one place whether it completed, was preempted, or blew its deadline."""

    step_task: asyncio.Task[R] = asyncio.create_task(func(*args, **kwargs))
    watcher = _cancellation_watcher(dbos) if preemptible else None
    cancelled_signal: Optional[asyncio.Future[None]] = (
        watcher.register(workflow_id, shard_key) if watcher is not None else None
    )
    try:
        watched: set[asyncio.Future[Any]] = {step_task}
        if cancelled_signal is not None:
            watched.add(cancelled_signal)
        # The signal resolves only on cancellation, so one wait decides the outcome.
        done, _ = await asyncio.wait(
            watched, timeout=timeout_seconds, return_when=asyncio.FIRST_COMPLETED
        )
        # A step that finished keeps its outcome, whatever else happened.
        if step_task in done:
            return step_task.result()
        abort: BaseException
        # A cancellation outranks a deadline reached at the same moment:
        # not checkpointing a cancelled workflow's step is the safer error.
        if cancelled_signal is not None and cancelled_signal in done:
            abort = DBOSWorkflowCancelledError(
                f"Workflow {workflow_id} is cancelled. Aborting preemptible step."
            )
        else:
            assert timeout_seconds is not None
            abort = DBOSStepTimeoutError(step_name, timeout_seconds)
        # Stop the step and let its cleanup finish before surfacing the reason.
        # wait_for would hand back a suppressed-cancel body's value (3.10-3.13).
        step_task.cancel()
        await asyncio.wait({step_task})
        outcome = None if step_task.cancelled() else step_task.exception()
        if outcome is not None and not isinstance(outcome, Exception):
            raise outcome
        raise abort from outcome
    finally:
        if watcher is not None and cancelled_signal is not None:
            watcher.unregister(workflow_id, shard_key, cancelled_signal)
        # Don't leak the step if the outer coroutine was itself cancelled,
        # and retrieve any outcome so asyncio doesn't log it as unhandled.
        if not step_task.done():
            step_task.cancel()
            try:
                await step_task
            except BaseException:
                pass
        elif not step_task.cancelled():
            step_task.exception()


def _retry_delay(
    interval_seconds: float,
    backoff_rate: float,
    max_interval_seconds: float,
    attempt: int,
) -> float:
    try:
        delay = interval_seconds * (backoff_rate**attempt)
    except OverflowError:
        # backoff_rate**attempt passed the largest float, long after the
        # delay reached the cap.
        delay = max_interval_seconds if interval_seconds > 0 else 0.0
    return min(delay, max_interval_seconds)


def durable_retry_reserved_ids(durable_retries: bool, max_attempts: int) -> int:
    """Step IDs a step reserves past its own: an attempt and a backoff sleep per retry."""
    return 2 * (max_attempts - 1) if durable_retries and max_attempts > 1 else 0


class _RetriedAttempt(NamedTuple):
    """A failed attempt that was retried, and when its backoff sleep ends."""

    error: Exception
    sleep_end_time: float


class _AttemptRetried(Exception):
    """Raised to leave a retried attempt's step context, so its span ends as failed."""

    def __init__(self, retried: _RetriedAttempt) -> None:
        super().__init__(str(retried.error))
        self.retried = retried


def _invoke_step_durable_retries(
    dbos: "DBOS",
    step_ctx: DBOSContext,
    step_partial: Callable[[], Union[R, Coroutine[Any, Any, R]]],
    *,
    is_async: bool,
    step_name: str,
    attributes: TracedAttributes,
    max_attempts: int,
    interval_seconds: float,
    backoff_rate: float,
    max_interval_seconds: float,
    should_retry: Optional[Callable[[BaseException], Union[bool, Awaitable[bool]]]],
) -> R | Coroutine[Any, Any, R]:
    """Run a step whose attempts and backoff sleeps are each checkpointed at their own
    step ID, attempt i at base + 2i and the sleep after it at base + 2i + 1."""
    base = step_ctx.function_id
    sys_db = dbos._sys_db

    def attempt_label(attempt: int) -> str:
        return f"attempt {attempt + 1} of {max_attempts}"

    def replay(ctx: DBOSContext, attempt: int) -> Union[NoResult, R, _RetriedAttempt]:
        recorded = sys_db.check_operation_execution(
            ctx.workflow_id, ctx.function_id, step_name
        )
        if recorded is None:
            dbos.logger.debug(f"Running step, id: {ctx.function_id}, name: {step_name}")
            return NoResult()
        dbos.logger.debug(f"Replaying step, id: {ctx.function_id}, name: {step_name}")
        if recorded["error"] is None:
            if recorded["output"] is None:
                raise Exception("Output and error are both None")
            return cast(
                R,
                deserialize_value(
                    recorded["output"], recorded["serialization"], dbos._serializer
                ),
            )
        try:
            error = deserialize_exception(
                recorded["error"], recorded["serialization"], dbos._serializer
            )
        except Exception as cause:
            raise DBOSUnserializableStepError(
                step_name,
                ctx.function_id,
                f"{attempt_label(attempt)} has a recorded exception that can no "
                f"longer be deserialized ({type(cause).__qualname__}: {cause}). "
                f"Was its exception class renamed, moved, or changed?",
            ) from cause
        # A recorded backoff sleep is what marks the failed attempt as retried.
        sleep = (
            None
            if attempt == max_attempts - 1
            else sys_db.check_operation_execution(
                ctx.workflow_id, ctx.function_id + 1, "DBOS.sleep"
            )
        )
        if sleep is None:
            raise error
        assert sleep["output"] is not None, "no recorded end time"
        end_time = deserialize_value(
            sleep["output"], sleep["serialization"], dbos._serializer
        )
        return _RetriedAttempt(error, cast(float, end_time))

    def new_result(ctx: DBOSContext, start_ms: int) -> OperationResultInternal:
        return {
            "workflow_uuid": ctx.workflow_id,
            "function_id": ctx.function_id,
            "function_name": step_name,
            "output": None,
            "error": None,
            "serialization": None,
            "started_at_epoch_ms": start_ms,
            "child_workflow_id": None,
        }

    def record_success(ctx: DBOSContext, start_ms: int, output: Any) -> None:
        result = new_result(ctx, start_ms)
        result["output"], result["serialization"] = serialize_value(
            output, None, dbos._serializer
        )
        sys_db.record_operation_result(result)

    def settle_failure(
        ctx: DBOSContext,
        start_ms: int,
        attempt: int,
        error: Exception,
        retryable: bool,
        errors: list[Exception],
    ) -> _RetriedAttempt:
        """Checkpoint a failed live attempt, then raise or return the retry to sleep on."""
        final: Optional[Exception] = None
        if not retryable:
            final = error
        elif attempt == max_attempts - 1:
            final = DBOSMaxStepRetriesExceeded(
                step_name, max_attempts, [*errors, error]
            )
        result = new_result(ctx, start_ms)
        try:
            # Read it back too: recovery must be able to decode what is recorded.
            serialized, serialization = serialize_exception(
                final if final is not None else error, None, dbos._serializer
            )
            deserialize_exception(serialized, serialization, dbos._serializer)
        except Exception as cause:
            final = DBOSUnserializableStepError(
                step_name,
                ctx.function_id,
                f"{attempt_label(attempt)} raised {type(error).__qualname__}: {error}, "
                f"which cannot be checkpointed ({type(cause).__qualname__}: {cause}). "
                f"Durable retries record every attempt's exception, so it must "
                f"survive serialization; raise a serializable exception to retry durably.",
            )
            final.__cause__ = error
            try:
                serialized, serialization = serialize_exception(
                    final, None, dbos._serializer
                )
            except Exception:
                raise final
        result["error"], result["serialization"] = serialized, serialization
        if final is not None:
            sys_db.record_operation_result(result)
            raise final
        delay = _retry_delay(
            interval_seconds, backoff_rate, max_interval_seconds, attempt
        )
        dbos.logger.warning(
            f"Step being durably retried (attempt {attempt + 1} of {max_attempts})",
            exc_info=error,
        )
        span = ctx.get_current_dbos_span()
        if span:
            span.add_event(
                f"Step attempt {attempt} failed",
                {"error": str(error), "retryIntervalSeconds": delay},
            )
        end_time = sys_db.record_step_retry(result, ctx.function_id + 1, delay)
        return _RetriedAttempt(error, end_time)

    def run_sync() -> R:
        errors: list[Exception] = []
        for attempt in range(max_attempts):
            attempt_ctx = step_ctx.step_ctx_at(base + 2 * attempt)
            try:
                with (
                    EnterDBOSStepCtx(attributes, attempt_ctx) as ctx,
                    EnterDBOSStepRetry(attempt, max_attempts),
                ):
                    replayed = replay(ctx, attempt)
                    if isinstance(replayed, _RetriedAttempt):
                        retried = replayed
                    elif not isinstance(replayed, NoResult):
                        return replayed
                    else:
                        start_ms = int(time.time() * 1000)
                        try:
                            output = cast(R, step_partial())
                        except DBOSWorkflowCancelledError:
                            raise
                        except Exception as error:
                            retryable = should_retry is None or bool(
                                should_retry(error)
                            )
                            retried = settle_failure(
                                ctx, start_ms, attempt, error, retryable, errors
                            )
                        else:
                            record_success(ctx, start_ms, output)
                            return output
                    raise _AttemptRetried(retried)
            except _AttemptRetried as failed:
                retried = failed.retried
            errors.append(retried.error)
            time.sleep(max(0.0, retried.sleep_end_time - time.time()))
        raise AssertionError("the last attempt returns or raises")

    async def run_async() -> R:
        await dbos._configure_asyncio_thread_pool()
        errors: list[Exception] = []
        for attempt in range(max_attempts):
            attempt_ctx = step_ctx.step_ctx_at(base + 2 * attempt)
            try:
                with (
                    EnterDBOSStepCtx(attributes, attempt_ctx) as ctx,
                    EnterDBOSStepRetry(attempt, max_attempts),
                ):
                    replayed = await asyncio.to_thread(replay, ctx, attempt)
                    if isinstance(replayed, _RetriedAttempt):
                        retried = replayed
                    elif not isinstance(replayed, NoResult):
                        return replayed
                    else:
                        start_ms = int(time.time() * 1000)
                        try:
                            output = await cast(Coroutine[Any, Any, R], step_partial())
                        except DBOSWorkflowCancelledError:
                            raise
                        except Exception as error:
                            retryable = True
                            if should_retry is not None:
                                verdict = should_retry(error)
                                if inspect.isawaitable(verdict):
                                    verdict = await verdict
                                retryable = bool(verdict)
                            retried = await asyncio.to_thread(
                                settle_failure,
                                ctx,
                                start_ms,
                                attempt,
                                error,
                                retryable,
                                errors,
                            )
                        else:
                            await asyncio.to_thread(
                                record_success, ctx, start_ms, output
                            )
                            return output
                    raise _AttemptRetried(retried)
            except _AttemptRetried as failed:
                retried = failed.retried
            errors.append(retried.error)
            await asyncio.sleep(max(0.0, retried.sleep_end_time - time.time()))
        raise AssertionError("the last attempt returns or raises")

    return run_async() if is_async else run_sync()


def invoke_step(
    dbos: "DBOS",
    step_ctx: DBOSContext,
    func: Callable[P, Coroutine[Any, Any, R]] | Callable[P, R],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    step_name: str,
    retries_allowed: bool,
    interval_seconds: float,
    max_attempts: int,
    backoff_rate: float,
    max_interval_seconds: float = DEFAULT_MAX_RETRY_INTERVAL_SECONDS,
    should_retry: Optional[
        Callable[[BaseException], Union[bool, Awaitable[bool]]]
    ] = None,
    preemptible: bool = False,
    timeout_seconds: Optional[float] = None,
    durable_retries: bool = False,
) -> R | Coroutine[Any, Any, R]:
    if durable_retries and not retries_allowed:
        raise DBOSException(
            f"Step {step_name} sets durable_retries without retries_allowed. "
            f"Durable retries require retries_allowed=True."
        )
    if durable_retries and max_attempts < 1:
        raise DBOSException(
            f"Step {step_name} has max_attempts={max_attempts}. "
            f"Durable retries need at least one attempt."
        )
    if (
        should_retry is not None
        and inspect.iscoroutinefunction(should_retry)
        and not inspect.iscoroutinefunction(func)
    ):
        raise DBOSException(
            f"Step {step_name} is sync but should_retry is async. "
            f"Use an async step to pair with an async validator."
        )
    if preemptible and not inspect.iscoroutinefunction(func):
        raise DBOSException(
            f"Step {step_name} is sync but preemptible=True. "
            f"Preemption is only supported for async steps."
        )
    if timeout_seconds is not None:
        if not inspect.iscoroutinefunction(func):
            raise DBOSException(
                f"Step {step_name} is sync but timeout_seconds is set. "
                f"Step timeouts are only supported for async steps."
            )
        if not (timeout_seconds > 0 and math.isfinite(timeout_seconds)):
            # `<= 0` would admit NaN, which silently disables the timeout.
            raise DBOSException(
                f"Step {step_name} has timeout_seconds={timeout_seconds}. "
                f"Step timeouts must be positive and finite."
            )

    attributes: TracedAttributes = {
        "name": step_name,
        "operationType": "step",
    }

    step_start_time = int(time.time() * 1000)
    attempts = max_attempts if retries_allowed else 1

    def on_exception(attempt: int, error: BaseException) -> float:
        dbos.logger.warning(
            f"Step being automatically retried (attempt {attempt + 1} of {attempts})",
            exc_info=error,
        )
        ctx = assert_current_dbos_context()
        span = ctx.get_current_dbos_span()
        if span:
            span.add_event(
                f"Step attempt {attempt} failed",
                {
                    "error": str(error),
                    "retryIntervalSeconds": interval_seconds,
                },
            )
        return _retry_delay(
            interval_seconds, backoff_rate, max_interval_seconds, attempt
        )

    def record_step_result(func: Callable[[], R]) -> R:
        ctx = assert_current_dbos_context()
        step_output: OperationResultInternal = {
            "workflow_uuid": ctx.workflow_id,
            "function_id": ctx.function_id,
            "function_name": step_name,
            "output": None,
            "error": None,
            "serialization": None,
            "started_at_epoch_ms": step_start_time,
            "child_workflow_id": None,
        }

        try:
            output = func()
        except DBOSWorkflowCancelledError:
            # The step was preempted by workflow cancellation. Don't record
            # an outcome — let the step be re-run on resume.
            raise
        except Exception as error:
            # A workflow can catch the failure and move on. Leaving a gap in the
            # journal would run the step again on recovery, possibly after compensation.
            fallback = None
            try:
                serialized_e, serialization = serialize_exception(
                    error, None, dbos._serializer
                )
            except Exception as cause:
                fallback = DBOSUnserializableStepError(
                    step_name,
                    ctx.function_id,
                    f"raised {type(error).__qualname__}, which could not be "
                    f"checkpointed ({type(cause).__qualname__}).",
                )
                serialized_e, serialization = serialize_exception(
                    fallback, None, dbos._serializer
                )
            step_output["error"] = serialized_e
            step_output["serialization"] = serialization
            dbos._sys_db.record_operation_result(step_output)
            if fallback is not None:
                raise fallback from error
            raise
        serialized_r, serialization = serialize_value(output, None, dbos._serializer)
        step_output["output"] = serialized_r
        step_output["serialization"] = serialization
        dbos._sys_db.record_operation_result(step_output)
        return output

    def check_existing_result() -> Union[NoResult, R]:
        ctx = assert_current_dbos_context()
        recorded_output = dbos._sys_db.check_operation_execution(
            ctx.workflow_id, ctx.function_id, step_name
        )
        if recorded_output:
            dbos.logger.debug(
                f"Replaying step, id: {ctx.function_id}, name: {attributes['name']}"
            )
            if recorded_output["error"] is not None:
                deserialized_error: Exception = deserialize_exception(
                    recorded_output["error"],
                    recorded_output["serialization"],
                    dbos._serializer,
                )
                raise deserialized_error
            elif recorded_output["output"] is not None:
                return cast(
                    R,
                    deserialize_value(
                        recorded_output["output"],
                        recorded_output["serialization"],
                        dbos._serializer,
                    ),
                )
            else:
                raise Exception("Output and error are both None")
        else:
            dbos.logger.debug(
                f"Running step, id: {ctx.function_id}, name: {attributes['name']}"
            )
            return NoResult()

    if preemptible or timeout_seconds is not None:
        async_func = cast(Callable[..., Coroutine[Any, Any, R]], func)
        step_partial: Callable[[], Union[R, Coroutine[Any, Any, R]]] = (
            functools.partial(
                _supervise_step,
                dbos,
                step_ctx.workflow_id,
                async_func,
                args,
                kwargs,
                step_name=step_name,
                preemptible=preemptible,
                timeout_seconds=timeout_seconds,
                shard_key=step_ctx.shard_key,
            )
        )
    else:
        step_partial = functools.partial(func, *args, **kwargs)
    if durable_retries:
        return _invoke_step_durable_retries(
            dbos,
            step_ctx,
            step_partial,
            is_async=inspect.iscoroutinefunction(func),
            step_name=step_name,
            attributes=attributes,
            max_attempts=max_attempts,
            interval_seconds=interval_seconds,
            backoff_rate=backoff_rate,
            max_interval_seconds=max_interval_seconds,
            should_retry=should_retry,
        )
    # The supervisor sits inside the retry layer, so each attempt gets a fresh
    # deadline and retry sleeps are not charged against it.
    stepOutcome = Outcome[R].make(step_partial)
    if retries_allowed:
        stepOutcome = stepOutcome.retry(
            max_attempts,
            on_exception,
            lambda i, e: DBOSMaxStepRetriesExceeded(step_name, i, e),
            should_retry,
        )

    outcome = (
        stepOutcome.then(record_step_result)
        .intercept(check_existing_result, dbos=dbos)
        .also(EnterDBOSStepCtx(attributes, step_ctx))
    )
    return outcome()


def run_step(
    dbos: "DBOS",
    step_ctx: Optional[DBOSContext],
    func: Callable[P, Coroutine[Any, Any, R]] | Callable[P, R],
    options: StepOptions,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> R:
    options = normalize_step_options(options)
    # If the step is called from a workflow, run it as a step.
    # Otherwise, run it as a normal function.
    if step_ctx and step_ctx.is_workflow():
        outcome = invoke_step(
            dbos,
            step_ctx,
            func,
            args,
            kwargs,
            step_name=options["name"] if options["name"] else func.__qualname__,
            retries_allowed=options["retries_allowed"],
            interval_seconds=options["interval_seconds"],
            max_attempts=options["max_attempts"],
            backoff_rate=options["backoff_rate"],
            max_interval_seconds=options["max_interval_seconds"],
            should_retry=options["should_retry"],
            preemptible=options["preemptible"],
            timeout_seconds=options["timeout_seconds"],
            durable_retries=options["durable_retries"],
        )
        if inspect.iscoroutinefunction(func):
            return dbos._background_event_loop.submit_coroutine(
                cast(Coroutine[Any, Any, R], outcome)
            )
        else:
            return cast(R, outcome)
    else:
        if inspect.iscoroutinefunction(func):

            async def runfunc() -> R:
                return await cast(Callable[P, Coroutine[Any, Any, R]], func)(
                    *args, **kwargs
                )

            return dbos._background_event_loop.submit_coroutine(runfunc())
        else:
            return cast(Callable[P, R], func)(*args, **kwargs)


async def run_step_async(
    dbos: "DBOS",
    step_ctx: Optional[DBOSContext],
    func: Callable[P, Coroutine[Any, Any, R]] | Callable[P, R],
    options: StepOptions,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> R:
    # If the step is called from a workflow, run it as a step.
    # Otherwise, run it as a normal function.
    options = normalize_step_options(options)
    if step_ctx and step_ctx.is_workflow():

        def invoke() -> Union[R, Coroutine[Any, Any, R]]:
            return invoke_step(
                dbos,
                step_ctx,
                func,
                args,
                kwargs,
                step_name=options["name"] if options["name"] else func.__qualname__,
                retries_allowed=options["retries_allowed"],
                interval_seconds=options["interval_seconds"],
                max_attempts=options["max_attempts"],
                backoff_rate=options["backoff_rate"],
                max_interval_seconds=options["max_interval_seconds"],
                should_retry=options["should_retry"],
                preemptible=options["preemptible"],
                timeout_seconds=options["timeout_seconds"],
                durable_retries=options["durable_retries"],
            )

        if inspect.iscoroutinefunction(func):
            # Async step: build the Pending outcome on the loop and await it.
            return await cast(Coroutine[Any, Any, R], invoke())
        else:
            # Sync step: run it off-loop so its DB checkpoints, body, and retry sleep don't block the loop.
            return await asyncio.to_thread(lambda: cast(R, invoke()))
    else:
        if inspect.iscoroutinefunction(func):
            return await cast(Callable[P, Coroutine[Any, Any, R]], func)(
                *args, **kwargs
            )
        else:
            return await asyncio.to_thread(
                lambda: cast(Callable[P, R], func)(*args, **kwargs)
            )


def decorate_step(
    dbosreg: "DBOSRegistry",
    *,
    name: Optional[str],
    retries_allowed: bool,
    interval_seconds: float,
    max_attempts: int,
    backoff_rate: float,
    max_interval_seconds: float = DEFAULT_MAX_RETRY_INTERVAL_SECONDS,
    should_retry: Optional[
        Callable[[BaseException], Union[bool, Awaitable[bool]]]
    ] = None,
    preemptible: bool = False,
    timeout_seconds: Optional[float] = None,
    durable_retries: bool = False,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        if durable_retries and not retries_allowed:
            raise DBOSException(
                f"Step {name or func.__qualname__} sets durable_retries without retries_allowed. "
                f"Durable retries require retries_allowed=True."
            )
        if durable_retries and max_attempts < 1:
            raise DBOSException(
                f"Step {name or func.__qualname__} has max_attempts={max_attempts}. "
                f"Durable retries need at least one attempt."
            )
        if preemptible and not inspect.iscoroutinefunction(func):
            raise DBOSException(
                f"Step {name or func.__qualname__} is sync but preemptible=True. "
                f"Preemption is only supported for async steps."
            )
        if timeout_seconds is not None:
            if not inspect.iscoroutinefunction(func):
                raise DBOSException(
                    f"Step {name or func.__qualname__} is sync but timeout_seconds is set. "
                    f"Step timeouts are only supported for async steps."
                )
            if not (timeout_seconds > 0 and math.isfinite(timeout_seconds)):
                raise DBOSException(
                    f"Step {name or func.__qualname__} has timeout_seconds={timeout_seconds}. "
                    f"Step timeouts must be positive and finite."
                )

        step_name = name if name is not None else func.__qualname__
        reserved_ids = durable_retry_reserved_ids(durable_retries, max_attempts)

        fi = get_or_create_func_info(func)

        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            # If the step is called from a workflow, run it as a step.
            # Otherwise, run it as a normal function.
            ctx = get_local_dbos_context()
            if ctx and ctx.is_workflow():
                if dbosreg.dbos is None:
                    raise DBOSException(
                        f"Function {step_name} invoked before DBOS initialized"
                    )
                rr: Optional[str] = check_required_roles(func, fi)
                with DBOSAssumeRole(rr):
                    return invoke_step(
                        dbosreg.dbos,
                        ctx.snapshot_step_ctx(reserve_ids=reserved_ids),
                        func,
                        args,
                        kwargs,
                        step_name=step_name,
                        retries_allowed=retries_allowed,
                        interval_seconds=interval_seconds,
                        max_attempts=max_attempts,
                        backoff_rate=backoff_rate,
                        max_interval_seconds=max_interval_seconds,
                        should_retry=should_retry,
                        preemptible=preemptible,
                        timeout_seconds=timeout_seconds,
                        durable_retries=durable_retries,
                    )
            else:
                return func(*args, **kwargs)

        wrapper = (
            _mark_coroutine(wrapper) if inspect.iscoroutinefunction(func) else wrapper  # type: ignore
        )

        set_dbos_func_name(func, step_name)
        set_dbos_func_name(wrapper, step_name)

        def temp_wf_sync(*args: Any, **kwargs: Any) -> Any:
            return wrapper(*args, **kwargs)

        async def temp_wf_async(*args: Any, **kwargs: Any) -> Any:
            return await wrapper(*args, **kwargs)

        temp_wf = temp_wf_async if inspect.iscoroutinefunction(func) else temp_wf_sync
        wrapped_wf = workflow_wrapper(dbosreg, temp_wf)
        set_dbos_func_name(temp_wf, "<temp>." + step_name)
        set_dbos_func_name(wrapped_wf, "<temp>." + step_name)
        dbosreg.register_wf_function(get_dbos_func_name(temp_wf), wrapped_wf)
        wrapper.__orig_func = temp_wf  # type: ignore
        set_func_info(wrapped_wf, fi)
        set_func_info(temp_wf, fi)

        return cast(Callable[P, R], wrapper)

    return decorator


def send_bulk(
    dbos: "DBOS",
    cur_ctx: Optional["DBOSContext"],
    messages: List[SendMessage],
    *,
    serialization_type: Optional[WorkflowSerializationFormat],
    function_name: str,
    span_name: str,
    send_to_forks: bool,
) -> None:
    """Send one or more messages, optionally as a step within a workflow.

    Underlies both `DBOS.send` (a single message) and `DBOS.send_bulk` (many),
    which differ only in the `function_name`/`span_name` they record. When
    `send_to_forks` is set, each message also reaches every workflow recursively
    forked from its destination.
    """
    if (
        serialization_type is None
        or serialization_type == WorkflowSerializationFormat.DEFAULT
    ):
        serialization_type = (
            cur_ctx.serialization_type
            if cur_ctx is not None
            else WorkflowSerializationFormat.DEFAULT
        )

    if cur_ctx and cur_ctx.is_workflow():
        # Inside a workflow, the entire send is recorded as a single step.
        attributes: TracedAttributes = {
            "name": span_name,
        }
        with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
            dbos._sys_db.send_bulk(
                messages,
                serialization_type=serialization_type,
                workflow_id=ctx.workflow_id,
                function_id=ctx.curr_step_function_id,
                function_name=function_name,
                send_to_forks=send_to_forks,
            )
    elif cur_ctx and cur_ctx.is_step():
        # Inside a step: not recorded, but fenced on the enclosing workflow's ownership.
        dbos._sys_db.send_bulk(
            messages,
            serialization_type=serialization_type,
            workflow_id=None,
            function_id=None,
            function_name=function_name,
            send_to_forks=send_to_forks,
            step_workflow_id=cur_ctx.workflow_id,
        )
    else:
        dbos._sys_db.send_bulk(
            messages,
            serialization_type=serialization_type,
            workflow_id=None,
            function_id=None,
            function_name=function_name,
            send_to_forks=send_to_forks,
        )


def set_event(
    dbos: "DBOS",
    cur_ctx: Optional["DBOSContext"],
    key: str,
    value: Any,
    *,
    serialization_type: WorkflowSerializationFormat,
) -> None:
    if (
        serialization_type is None
        or serialization_type == WorkflowSerializationFormat.DEFAULT
    ):
        serialization_type = (
            cur_ctx.serialization_type
            if cur_ctx is not None
            else WorkflowSerializationFormat.DEFAULT
        )

    if cur_ctx is not None:
        if cur_ctx.is_workflow():
            # If called from a workflow function, run as a step
            attributes: TracedAttributes = {
                "name": "set_event",
            }
            with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
                dbos._sys_db.set_event_from_workflow(
                    ctx.workflow_id,
                    ctx.curr_step_function_id,
                    key,
                    value,
                    serialization_type=serialization_type,
                )
        elif cur_ctx.is_step():
            dbos._sys_db.set_event_from_step(
                cur_ctx.workflow_id,
                cur_ctx.curr_step_function_id,
                key,
                value,
                serialization_type=serialization_type,
            )
        else:
            raise DBOSException(
                "set_event() must be called from within a workflow or step"
            )
    else:
        raise DBOSException("set_event() must be called from within a workflow or step")


def record_sleep(
    dbos: "DBOS", cur_ctx: Optional["DBOSContext"], seconds: float
) -> float:
    if cur_ctx is not None:
        # Must call it within a workflow
        assert cur_ctx.is_workflow(), "sleep() must be called from within a workflow"
        attributes: TracedAttributes = {
            "name": "sleep",
        }
        with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
            return dbos._sys_db.record_sleep(
                ctx.workflow_id,
                ctx.curr_step_function_id,
                seconds,
                project_completion_time=True,
            )
    else:
        # Cannot call it from outside of a workflow
        raise DBOSException("sleep() must be called from within a workflow")


def suspend_hooks(dbos: "DBOS", op: str) -> "Suspend":
    hooks = dbos._sys_db.suspend
    if hooks is None:
        raise DBOSException(
            f"{op}(suspend=True) requires suspend mode, a Transact Enterprise "
            "feature: set suspend_mode to True in the DBOS configuration."
        )
    return hooks


def result_suspend_hooks(
    dbos: "DBOS", ctx: Optional["DBOSContext"], fn: str = "get_result"
) -> Tuple["Suspend", str]:
    """The suspend hooks and calling workflow's ID for fn(suspend=True), which only a
    workflow on an unsharded Postgres or SQLite system database may call."""
    if ctx is None or not ctx.is_workflow():
        raise DBOSException(f"{fn}(suspend=True) must be called from within a workflow")
    hooks = suspend_hooks(dbos, fn)
    if dbos._sys_db.sharded:
        raise DBOSException(
            f"{fn}(suspend=True) is not supported on a sharded system database"
        )
    if dbos._sys_db._is_cockroach:
        raise DBOSException(f"{fn}(suspend=True) is not supported on CockroachDB")
    return hooks, ctx.workflow_id


def record_sleep_suspend(
    dbos: "DBOS", cur_ctx: Optional["DBOSContext"], seconds: float
) -> float:
    """Park the workflow for a suspend-mode sleep, or return the seconds to sleep in place."""
    if cur_ctx is None or not cur_ctx.is_workflow():
        raise DBOSException("sleep() must be called from within a workflow")
    hooks = suspend_hooks(dbos, "sleep")
    attributes: TracedAttributes = {"name": "sleep"}
    with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
        return hooks.sleep_suspend(ctx.workflow_id, ctx.curr_step_function_id, seconds)


def write_stream(
    dbos: "DBOS",
    step_ctx: Optional["DBOSContext"],
    key: str,
    value: Any,
    *,
    serialization_type: WorkflowSerializationFormat,
) -> None:
    if (
        serialization_type is None
        or serialization_type == WorkflowSerializationFormat.DEFAULT
    ):
        serialization_type = (
            step_ctx.serialization_type
            if step_ctx is not None
            else WorkflowSerializationFormat.DEFAULT
        )

    if step_ctx is not None:
        # Must call it within a workflow
        if step_ctx.is_workflow():
            attributes: TracedAttributes = {
                "name": "write_stream",
            }
            with EnterDBOSStepCtx(attributes, step_ctx) as ctx:
                dbos._sys_db.write_stream_from_workflow(
                    ctx.workflow_id,
                    ctx.function_id,
                    key,
                    value,
                    serialization_type=serialization_type,
                )
        elif step_ctx.is_step():
            dbos._sys_db.write_stream_from_step(
                step_ctx.workflow_id,
                step_ctx.function_id,
                key,
                value,
                serialization_type=serialization_type,
            )
        else:
            raise DBOSException(
                "write_stream() must be called from within a workflow or step"
            )
    else:
        # Cannot call it from outside of a workflow
        raise DBOSException(
            "write_stream() must be called from within a workflow or step"
        )


def close_stream(dbos: "DBOS", step_ctx: Optional["DBOSContext"], key: str) -> None:
    if step_ctx is not None:
        # Must call it within a workflow or step
        if step_ctx.is_workflow():
            attributes: TracedAttributes = {
                "name": "close_stream",
            }
            with EnterDBOSStepCtx(attributes, step_ctx) as ctx:
                dbos._sys_db.close_stream_from_workflow(
                    ctx.workflow_id, ctx.function_id, key
                )
        elif step_ctx.is_step():
            dbos._sys_db.close_stream_from_step(
                step_ctx.workflow_id, step_ctx.function_id, key
            )
        else:
            raise DBOSException(
                "close_stream() must be called from within a workflow or step"
            )
    else:
        # Cannot call it from outside of a workflow
        raise DBOSException(
            "close_stream() must be called from within a workflow or step"
        )


_READ_STREAM_FUNCTION_NAME = "DBOS.readStream"
# How often a reader re-checks its own workflow for cancellation while it reads.
_STREAM_CANCEL_CHECK_INTERVAL_SEC = 1.0
_READ_STREAM_OFFSET_FUNCTION_NAME = "DBOS.readStreamOffset"
# How many consecutive values a reader fetches in one round trip. Written values never change, so reading ahead is safe.
_STREAM_READ_BATCH_SIZE = 100

# Returned by _StreamReadCheckpoint.replay when a step has no recorded result and must be read live.
_no_recorded_value = object()


class _StreamReadCheckpoint:
    """Checkpoints the values a workflow reads from a stream, one step per value.

    A replayed reader re-yields its recorded values instead of re-reading a stream
    that may have advanced since, so it observes the sequence it originally did.
    Reads from a step or from outside a workflow are not recorded.
    """

    def __init__(self, key: str, function_name: str, enabled: bool) -> None:
        # The reading workflow's system database, set once bound to it. A client reads the
        # stream from its own, which need not be the one the workflow's steps are recorded in.
        self._sys_db: "SystemDatabase"
        self._key = key
        self._function_name = function_name
        self._enabled = enabled
        self._ctx: Optional[DBOSContext] = None
        self._bound = False
        self._last_cancel_check = time.time()
        # Function ids are allocated in order, so the first miss proves every later one misses too.
        self._replaying = True
        self._started_at_epoch_ms = 0
        # Whether this reader currently holds a reserved step that is not yet recorded.
        self._in_flight = False

    def begin(self) -> Optional[DBOSContext]:
        """Reserve the step that records the next value, or None if this read is not checkpointed."""
        if not self._enabled:
            return None
        if not self._bound:
            self._bound = True
            ctx = get_local_dbos_context()
            # Bind once and hold the context: a nested step call swaps the contextvar out from under us.
            if ctx is not None and ctx.is_workflow():
                from dbos._dbos import _get_dbos_instance

                self._ctx = ctx
                self._sys_db = _get_dbos_instance()._sys_db
        if self._ctx is None:
            return None
        # Sequential reads record before they yield and so never overlap; an overlap means the reads are concurrent and their step ids depend on scheduling. Every read shares one function name, so the step-name guard would not catch the resulting swap on replay.
        if self._ctx.active_stream_reads > 0:
            raise DBOSStreamNondeterminismError(self._ctx.workflow_id, self._key)
        self._ctx.active_stream_reads += 1
        self._in_flight = True
        # Started when the read began, so the recorded step spans the wait for the value.
        self._started_at_epoch_ms = int(time.time() * 1000)
        return self._ctx.snapshot_step_ctx()

    def end(self) -> None:
        """Release the reserved step once its outcome is settled. Idempotent."""
        if not self._in_flight:
            return
        self._in_flight = False
        if self._ctx is not None:
            self._ctx.active_stream_reads -= 1

    def replay(self, step_ctx: Optional[DBOSContext]) -> Any:
        """Return the value recorded for this step, or _no_recorded_value to read it live."""
        if step_ctx is None or not self._replaying:
            return _no_recorded_value
        recorded = self._sys_db.check_operation_execution(
            step_ctx.workflow_id, step_ctx.function_id, self._function_name
        )
        if recorded is None:
            self._replaying = False
            return _no_recorded_value
        dbos_logger.debug(
            f"Replaying readStream, id: {step_ctx.function_id}, key: {self._key}"
        )
        if recorded["error"] is not None:
            # A timeout is the only failure recorded here; a replay re-raises it without waiting.
            raise deserialize_exception(
                recorded["error"], recorded["serialization"], self._sys_db.serializer
            )
        return deserialize_value(
            recorded["output"], recorded["serialization"], self._sys_db.serializer
        )

    def check_cancelled(self) -> None:
        """Raise if the reading workflow has been cancelled, probing at most once an interval.

        The replay probe stops querying once past the frontier, so nothing else would notice.
        """
        if self._ctx is None:
            return
        now = time.time()
        if now - self._last_cancel_check < _STREAM_CANCEL_CHECK_INTERVAL_SEC:
            return
        self._last_cancel_check = now
        status = self._sys_db.get_workflow_status(self._ctx.workflow_id)
        if (
            status is not None
            and status["status"] == WorkflowStatusString.CANCELLED.value
        ):
            raise DBOSWorkflowCancelledError(
                f"Workflow {self._ctx.workflow_id} is cancelled. Aborting read_stream."
            )

    def record(self, step_ctx: Optional[DBOSContext], value: Any) -> None:
        """Record a value delivered to the workflow, in the app's serializer as step outputs are.

        Checkpoints are read back only by this runtime replaying this workflow, never across
        languages, so they do not follow the workflow's declared interop format.
        """
        if step_ctx is None:
            return
        output, serialization = serialize_value(value, None, self._sys_db.serializer)
        result: OperationResultInternal = {
            "workflow_uuid": step_ctx.workflow_id,
            "function_id": step_ctx.function_id,
            "function_name": self._function_name,
            "started_at_epoch_ms": self._started_at_epoch_ms,
            "output": output,
            "serialization": serialization,
            "error": None,
            "child_workflow_id": None,
        }
        # The bound context's token, as the reader may be consumed where that context is not active.
        self._sys_db.record_operation_result(result, owner_xid=step_ctx.owner_xid)
        self.end()

    def record_timeout(self, step_ctx: Optional[DBOSContext], error: Exception) -> None:
        """Record that the wait for this value timed out, so a replay raises it rather than waiting.

        A timeout is an outcome rather than a failure of the read, the same way get_event records
        the None it returns, and it is the failure a workflow is most likely to catch and act on.
        """
        if step_ctx is None:
            return
        serialized, serialization = serialize_exception(
            error, None, self._sys_db.serializer
        )
        result: OperationResultInternal = {
            "workflow_uuid": step_ctx.workflow_id,
            "function_id": step_ctx.function_id,
            "function_name": self._function_name,
            "started_at_epoch_ms": self._started_at_epoch_ms,
            "output": None,
            "serialization": serialization,
            "error": serialized,
            "child_workflow_id": None,
        }
        self._sys_db.record_operation_result(result, owner_xid=step_ctx.owner_xid)
        self.end()


def read_stream_offset(
    sys_db: "SystemDatabase",
    workflow_id: str,
    key: str,
    offset: int,
    *,
    polling_interval: Optional[float] = None,
    timeout_seconds: Optional[float] = None,
    checkpoint: bool = True,
    shard_key: Optional[str] = None,
) -> Any:
    """Return the single value at one offset of a stream, waiting for it to be written."""
    values = read_stream(
        sys_db,
        workflow_id,
        key,
        offset=offset,
        polling_interval=polling_interval,
        timeout_seconds=timeout_seconds,
        function_name=_READ_STREAM_OFFSET_FUNCTION_NAME,
        checkpoint=checkpoint,
        batch_size=1,
        shard_key=shard_key,
    )
    try:
        for value in values:
            return value
        # The stream ended before reaching this offset, so no value will ever arrive.
        raise DBOSStreamTimeoutError(workflow_id, key)
    finally:
        # Close rather than abandon, so the listener is unregistered here and not at collection.
        values.close()


async def read_stream_offset_async(
    sys_db: "SystemDatabase",
    workflow_id: str,
    key: str,
    offset: int,
    *,
    polling_interval: Optional[float] = None,
    timeout_seconds: Optional[float] = None,
    checkpoint: bool = True,
    shard_key: Optional[str] = None,
) -> Any:
    """Return the single value at one offset of a stream, waiting for it to be written."""
    values = read_stream_async(
        sys_db,
        workflow_id,
        key,
        offset=offset,
        polling_interval=polling_interval,
        timeout_seconds=timeout_seconds,
        function_name=_READ_STREAM_OFFSET_FUNCTION_NAME,
        checkpoint=checkpoint,
        batch_size=1,
        shard_key=shard_key,
    )
    try:
        async for value in values:
            return value
        # The stream ended before reaching this offset, so no value will ever arrive.
        raise DBOSStreamTimeoutError(workflow_id, key)
    finally:
        # Close rather than abandon, so the listener is unregistered here and not at collection.
        await values.aclose()


def read_stream(
    sys_db: "SystemDatabase",
    workflow_id: str,
    key: str,
    *,
    offset: int,
    polling_interval: Optional[float] = None,
    timeout_seconds: Optional[float] = None,
    function_name: str = _READ_STREAM_FUNCTION_NAME,
    checkpoint: bool = True,
    batch_size: int = _STREAM_READ_BATCH_SIZE,
    shard_key: Optional[str] = None,
) -> Generator[Any, Any, None]:
    """Yield a stream's values in order, checkpointing each one when read from a workflow."""
    if timeout_seconds is not None and timeout_seconds < 0:
        raise ValueError(f"timeout_seconds must not be negative, got {timeout_seconds}")
    # A zero or negative interval never waits, so the reader would spin on the database.
    if polling_interval is not None and (
        not math.isfinite(polling_interval) or polling_interval < 0.001
    ):
        raise ValueError(
            f"polling_interval_sec must be a finite number at least 0.001 seconds, got {polling_interval}"
        )
    if polling_interval is None:
        polling_interval = sys_db._notification_listener_polling_interval_sec
    recorder = _StreamReadCheckpoint(key, function_name, checkpoint)
    # Bound per call, never across a yield, which would leak into the consumer's context.
    target_key = {workflow_id: shard_key}
    with bind_shard_keys(target_key):
        event, payload = sys_db.register_stream_listener(workflow_id, key)
    initial_offset = offset
    final_read = False
    # Serialized values read ahead of offset; pending[0] is always the value at offset.
    pending: Deque[Tuple[Optional[str], Optional[str]]] = deque()
    try:
        while True:
            # One step per delivered value, reserved before the read so it spans the wait.
            step_ctx = recorder.begin()
            recorder.check_cancelled()
            # The timeout is per value: the clock restarts every time one is delivered.
            deadline = (
                time.time() + timeout_seconds if timeout_seconds is not None else None
            )
            recorded = recorder.replay(step_ctx)
            if recorded is not _no_recorded_value:
                # Settled from history, so the step is no longer in flight.
                recorder.end()
                if is_stream_closed_sentinel(recorded):
                    return
                yield recorded
                offset += 1
                continue
            row: Optional[Tuple[Optional[str], Optional[str]]] = None
            while True:
                if pending:
                    # Read ahead by an earlier round trip; written values never change.
                    row = pending.popleft()
                    break
                # Clear before reading so a notification arriving after the read
                # leaves the event set and the wait below returns immediately.
                event.clear()
                # One round trip for the next values and the workflow's status.
                with bind_shard_keys(target_key):
                    status, values = sys_db.read_stream_values(
                        workflow_id,
                        key,
                        offset,
                        batch_size,
                        initial_offset > 0 and offset == initial_offset,
                    )
                if status is None:
                    raise DBOSNonExistentWorkflowError("target", workflow_id)
                if values:
                    row = values[0]
                    # A rewind can delete a close sentinel, so read one only at its own offset.
                    for later in values[1:]:
                        if is_serialized_stream_closed_sentinel(*later):
                            break
                        pending.append(later)
                    break
                if final_read:
                    break
                # No value yet: stop if the workflow is done, else wait for a
                # notification. Workflow completion fires none, so the wait
                # is bounded by the polling interval to notice termination.
                if not workflow_is_active(status):
                    # Cancel and timeout set a terminal status out-of-band while the workflow is still writing, so drain to the first empty offset before stopping.
                    final_read = True
                    continue
                wait_for = polling_interval
                if deadline is not None:
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        error = DBOSStreamTimeoutError(
                            workflow_id, key, timeout_seconds
                        )
                        recorder.record_timeout(step_ctx, error)
                        raise error
                    wait_for = min(remaining, polling_interval)
                recorder.check_cancelled()
                event.wait(timeout=wait_for)
            # Deserialized only when delivered, so a value that cannot be deserialized fails its own read and no earlier one.
            value = (
                _no_stream_value
                if row is None
                else deserialize_value(row[0], row[1], sys_db.serializer)
            )
            if value is _no_stream_value or is_stream_closed_sentinel(value):
                # The end is recorded too, so a replay stops exactly where this read did.
                recorder.record(step_ctx, _dbos_stream_closed_sentinel)
                return
            # Recorded before the yield, so a crash after the workflow acts on the value still replays it.
            recorder.record(step_ctx, value)
            yield value
            offset += 1
    finally:
        # Release the reserved step if the read was abandoned or raised mid-flight.
        recorder.end()
        sys_db.unregister_stream_listener(payload, event)


async def read_stream_async(
    sys_db: "SystemDatabase",
    workflow_id: str,
    key: str,
    *,
    offset: int,
    polling_interval: Optional[float] = None,
    timeout_seconds: Optional[float] = None,
    function_name: str = _READ_STREAM_FUNCTION_NAME,
    checkpoint: bool = True,
    batch_size: int = _STREAM_READ_BATCH_SIZE,
    shard_key: Optional[str] = None,
) -> AsyncGenerator[Any, None]:
    """Yield a stream's values in order, checkpointing each one when read from a workflow."""
    if timeout_seconds is not None and timeout_seconds < 0:
        raise ValueError(f"timeout_seconds must not be negative, got {timeout_seconds}")
    # A zero or negative interval never waits, so the reader would spin on the database.
    if polling_interval is not None and (
        not math.isfinite(polling_interval) or polling_interval < 0.001
    ):
        raise ValueError(
            f"polling_interval_sec must be a finite number at least 0.001 seconds, got {polling_interval}"
        )
    if polling_interval is None:
        polling_interval = sys_db._notification_listener_polling_interval_sec
    recorder = _StreamReadCheckpoint(key, function_name, checkpoint)
    # Bound per call, never across a yield, which would leak into the consumer's context.
    target_key = {workflow_id: shard_key}
    with bind_shard_keys(target_key):
        event, payload = sys_db.register_stream_listener(workflow_id, key)
    initial_offset = offset
    final_read = False
    # Serialized values read ahead of offset; pending[0] is always the value at offset.
    pending: Deque[Tuple[Optional[str], Optional[str]]] = deque()
    try:
        while True:
            # One step per delivered value, reserved before the read so it spans the wait.
            step_ctx = recorder.begin()
            # Without a step to record, the recorder has nothing to check, so skip its thread hops.
            if step_ctx is not None:
                await asyncio.to_thread(recorder.check_cancelled)
            # The timeout is per value: the clock restarts every time one is delivered.
            deadline = (
                time.time() + timeout_seconds if timeout_seconds is not None else None
            )
            recorded = (
                _no_recorded_value
                if step_ctx is None
                else await asyncio.to_thread(recorder.replay, step_ctx)
            )
            if recorded is not _no_recorded_value:
                # Settled from history, so the step is no longer in flight.
                recorder.end()
                if is_stream_closed_sentinel(recorded):
                    return
                yield recorded
                offset += 1
                continue
            row: Optional[Tuple[Optional[str], Optional[str]]] = None
            while True:
                if pending:
                    # Read ahead by an earlier round trip; written values never change.
                    row = pending.popleft()
                    break
                # Clear before reading so a notification arriving after the read
                # leaves the event set and the wait below returns immediately.
                event.clear()
                # One round trip for the next values and the workflow's status.
                with bind_shard_keys(target_key):
                    status, values = await asyncio.to_thread(
                        sys_db.read_stream_values,
                        workflow_id,
                        key,
                        offset,
                        batch_size,
                        initial_offset > 0 and offset == initial_offset,
                    )
                if status is None:
                    raise DBOSNonExistentWorkflowError("target", workflow_id)
                if values:
                    row = values[0]
                    # A rewind can delete a close sentinel, so read one only at its own offset.
                    for later in values[1:]:
                        if is_serialized_stream_closed_sentinel(*later):
                            break
                        pending.append(later)
                    break
                if final_read:
                    break
                # No value yet: stop if the workflow is done, else await a
                # notification, re-reading at the fallback interval in case one
                # was dropped.
                if not workflow_is_active(status):
                    # Cancel and timeout set a terminal status out-of-band while the workflow is still writing, so drain to the first empty offset before stopping.
                    final_read = True
                    continue
                wait_for = polling_interval
                if deadline is not None:
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        error = DBOSStreamTimeoutError(
                            workflow_id, key, timeout_seconds
                        )
                        await asyncio.to_thread(
                            recorder.record_timeout, step_ctx, error
                        )
                        raise error
                    wait_for = min(remaining, polling_interval)
                if step_ctx is not None:
                    await asyncio.to_thread(recorder.check_cancelled)
                await event.wait_async(timeout=wait_for)
            # Deserialized only when delivered.
            value = (
                _no_stream_value
                if row is None
                else deserialize_value(row[0], row[1], sys_db.serializer)
            )
            if value is _no_stream_value or is_stream_closed_sentinel(value):
                # The end is recorded too, so a replay stops exactly where this read did.
                if step_ctx is not None:
                    await asyncio.to_thread(
                        recorder.record, step_ctx, _dbos_stream_closed_sentinel
                    )
                return
            # Recorded before the yield, so a crash after the workflow acts on the value still replays it.
            if step_ctx is not None:
                await asyncio.to_thread(recorder.record, step_ctx, value)
            yield value
            offset += 1
    finally:
        # Release the reserved step if the read was abandoned or raised mid-flight.
        recorder.end()
        sys_db.unregister_stream_listener(payload, event)


def _validate_enqueue_only_options(
    options: WorkflowStartOptions, queue: Optional[str]
) -> None:
    """Reject enqueue options on a workflow that is not being enqueued."""
    if queue is not None:
        return
    set_options = [
        name
        for name, value in (
            ("deduplication_id", options.deduplication_id),
            ("priority", options.priority),
            ("queue_partition_key", options.queue_partition_key),
            ("delay_seconds", options.delay_until_epoch_ms),
        )
        if value is not None
    ]
    if set_options:
        raise DBOSException(
            f"Enqueue option(s) {', '.join(set_options)} set on a workflow that is not being enqueued. "
            "These options are only supported when enqueueing a workflow onto a queue."
        )


def _resolve_duplication_policy(
    options: WorkflowStartOptions, queue: Optional[str]
) -> Optional[DuplicationPolicy]:
    """Validate the ambient duplication policy for this enqueue and return it."""
    validate_duplication_policy(
        options.duplication_policy, queue, options.deduplication_id
    )
    return options.duplication_policy


def _enqueue_options_internal(options: WorkflowStartOptions) -> EnqueueOptionsInternal:
    return EnqueueOptionsInternal(
        deduplication_id=options.deduplication_id,
        priority=options.priority,
        app_version=options.app_version,
        queue_partition_key=options.queue_partition_key,
        delay_until_epoch_ms=options.delay_until_epoch_ms,
        debounce_deadline_epoch_ms=options.debounce_deadline_epoch_ms,
        is_debounced=options.is_debounced,
        application_name=options.debounce_application_name,
    )


def _get_timeout_deadline(
    new_wf_ctx: DBOSContext, queue: Optional[str]
) -> tuple[Optional[int], Optional[int]]:
    """The timeout and deadline of the workflow new_wf_ctx was built to start."""
    options = new_wf_ctx.start_options
    # If a timeout is explicitly specified, use it over any propagated deadline
    if options.workflow_timeout_ms:
        if queue:
            # Queued workflows are assigned a deadline on dequeue
            return options.workflow_timeout_ms, None
        else:
            # Otherwise, compute the deadline immediately
            return (
                options.workflow_timeout_ms,
                int(time.time() * 1000) + options.workflow_timeout_ms,
            )
    if options.ignore_propagated_deadline:
        return None, None
    # Otherwise, return the propagated deadline, if any
    return None, new_wf_ctx.workflow_deadline_epoch_ms

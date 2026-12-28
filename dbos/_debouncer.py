import asyncio
import json
import time
import types
from contextlib import nullcontext
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Coroutine,
    Dict,
    Generic,
    Literal,
    Optional,
    ParamSpec,
    Tuple,
    TypedDict,
    TypeVar,
    Union,
    cast,
)

import sqlalchemy as sa

from dbos._client import (
    _DEBOUNCE_STEP,
    DBOSClient,
    EnqueueOptions,
    WorkflowHandleClientAsyncPolling,
    WorkflowHandleClientPolling,
    _client_child_workflow_id,
    _client_step_context,
    _client_step_creator_xid,
)
from dbos._context import (
    DBOSContext,
    EnterDBOSStepCtx,
    SetWorkflowDebounce,
    SetWorkflowID,
    get_workflow_start_options,
    snapshot_step_context,
    take_assigned_workflow_id,
)
from dbos._core import WorkflowHandleAsyncPolling, WorkflowHandlePolling
from dbos._enqueue_options import validate_object_options
from dbos._error import DBOSException, DBOSQueueDeduplicatedError
from dbos._queue import _INTERNAL_QUEUE_CONSTRUCTION, Queue
from dbos._registrations import (
    get_config_name,
    get_dbos_class_name,
    get_dbos_func_name,
    get_func_info,
    get_object_identity,
    object_class,
    workflow_serialization_type,
)
from dbos._serialization import PortableWorkflowError, serialize_args
from dbos._sys_db import DebounceIdentity, DebounceResult

if TYPE_CHECKING:
    from dbos._dbos import WorkflowHandle, WorkflowHandleAsync

P = ParamSpec("P")  # A generic type for workflow parameters
R = TypeVar("R", covariant=True)  # A generic type for workflow return values


def _resolve_queue_name(queue: Optional[Union[Queue, str]]) -> Optional[str]:
    if queue is None:
        return None
    if isinstance(queue, Queue):
        return queue.name
    return queue


def debounce_deduplication_id(
    workflow_name: str, debounce_key: str, identity: DebounceIdentity
) -> str:
    """Shared across SDKs, so fixed: "<workflow>-<key>" with no identity, else "<workflow>-" and
    JSON.stringify([queue_partition_key, config_name, object_name, object_id, key])."""
    fields = [
        identity["queue_partition_key"],
        identity["config_name"],
        identity["object_name"],
        identity["object_id"],
    ]
    if all(f is None for f in fields):
        return f"{workflow_name}-{debounce_key}"
    encoded = json.dumps(
        fields + [debounce_key], separators=(",", ":"), ensure_ascii=False
    )
    return f"{workflow_name}-{encoded}"


def _is_queue_deduplicated_error(e: BaseException) -> bool:
    """True if ``e`` is a queue-deduplication error, including its replay form.

    When an in-workflow debounce's fresh enqueue loses the dedup race, the
    DBOSQueueDeduplicatedError is checkpointed at the parent's function ID. On
    replay it is re-raised from that checkpoint, but a checkpoint stored in portable
    (cross-language JSON) serialization deserializes to a PortableWorkflowError
    (which carries the original type name), not the original type. Match both so
    the retry loop still recognizes the collision on replay instead of erroring.
    """
    if isinstance(e, DBOSQueueDeduplicatedError):
        return True
    if isinstance(e, PortableWorkflowError):
        return e.name == DBOSQueueDeduplicatedError.__name__
    return False


def _reject_conflicting_options(
    *,
    has_deduplication_id: bool,
    has_delay: bool,
    has_priority: bool,
    has_return_existing: bool = False,
    has_reject_reuse_policy: bool = False,
) -> None:
    """A debounce owns the workflow's deduplication ID (the debounce key) and its
    delay (the debounce period), so a caller must not also set them, nor a
    duplication policy over the key the debounce owns. Priority is not supported
    for debounced workflows."""
    if has_deduplication_id:
        raise DBOSException(
            "Cannot debounce a workflow with a deduplication_id set: the debounce "
            "key is used as the workflow's deduplication ID."
        )
    if has_delay:
        raise DBOSException(
            "Cannot debounce a workflow with a delay set: the debounce period "
            "controls the workflow's delay."
        )
    if has_priority:
        raise DBOSException(
            "Cannot debounce a workflow with a priority set: priority is not "
            "supported for debounced workflows."
        )
    if has_return_existing:
        raise DBOSException(
            "Cannot debounce a workflow with duplication_policy 'return-existing': "
            "a debounce owns the workflow's deduplication behavior."
        )
    if has_reject_reuse_policy:
        raise DBOSException(
            "Cannot debounce a workflow with workflow_id_reuse_policy 'reject': "
            "a debounce owns how its workflow is started."
        )


# The action a debounce caller should take after a bounce attempt.
_BounceAction = Literal["return", "enqueue", "raise", "retry"]


def _classify_bounce(
    result: DebounceResult, workflow_name: str, target_application_name: Optional[str]
) -> _BounceAction:
    """Decide what a debounce caller should do after a bounce attempt.

    - "return": an existing debounced workflow was extended; return a handle to
      ``result["bounced_workflow_id"]``.
    - "enqueue": the key is unheld; enqueue a fresh debounced workflow.
    - "raise": the key is held by a non-debounced workflow, by a different
      workflow (or another partition, instance or object) whose debounce key
      collides, or by an application other than the target; surface the conflict.
    - "retry": a same-name debounced holder flipped out of DELAYED mid-bounce
      (a rare race); retry the bounce.
    """
    if result["bounced_workflow_id"] is not None:
        return "return"
    if result["holder_workflow_id"] is None:
        return "enqueue"
    if not result["holder_is_debounced"]:
        return "raise"
    if result["holder_workflow_name"] != workflow_name:
        return "raise"
    # Results recorded before the field existed matched on name alone.
    if not result.get("holder_identity_matches", True):
        return "raise"
    # A foreign holder never leaves DELAYED on the target's account, so retrying would spin.
    holder_app = result.get("holder_application_name")
    if target_application_name is not None and holder_app is not None:
        if holder_app != target_application_name:
            return "raise"
    return "retry"


# Parameters for the debouncer
class DebouncerOptions(TypedDict):
    workflow_name: str
    debounce_timeout_sec: Optional[float]
    queue_name: Optional[str]
    # The application the debounce acts for; None means the caller's own.
    application_name: Optional[str]


class Debouncer(Generic[P, R]):

    def __init__(
        self,
        workflow_name: str,
        *,
        debounce_timeout_sec: Optional[float] = None,
        queue: Optional[Union[Queue, str]] = None,
        application_name: Optional[str] = None,
    ):
        self.func_name = workflow_name
        self.options: DebouncerOptions = {
            "debounce_timeout_sec": debounce_timeout_sec,
            "queue_name": _resolve_queue_name(queue),
            "workflow_name": workflow_name,
            "application_name": application_name,
        }

    @staticmethod
    def create(
        workflow: Callable[P, R],
        *,
        debounce_timeout_sec: Optional[float] = None,
        queue: Optional[Union[Queue, str]] = None,
        application_name: Optional[str] = None,
    ) -> "Debouncer[P, R]":

        if isinstance(workflow, (types.MethodType)):
            raise TypeError("Only workflow functions may be debounced, not methods")
        return Debouncer[P, R](
            get_dbos_func_name(workflow),
            debounce_timeout_sec=debounce_timeout_sec,
            queue=queue,
            application_name=application_name,
        )

    @staticmethod
    def create_async(
        workflow: Callable[P, Coroutine[Any, Any, R]],
        *,
        debounce_timeout_sec: Optional[float] = None,
        queue: Optional[Union[Queue, str]] = None,
        application_name: Optional[str] = None,
    ) -> "Debouncer[P, R]":

        if isinstance(workflow, (types.MethodType)):
            raise TypeError("Only workflow functions may be debounced, not methods")
        return Debouncer[P, R](
            get_dbos_func_name(workflow),
            debounce_timeout_sec=debounce_timeout_sec,
            queue=queue,
            application_name=application_name,
        )

    def _bounce(
        self,
        dbos: Any,
        func: Callable[..., Any],
        queue_name: str,
        deduplication_id: str,
        debounce_period_sec: float,
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
        identity: DebounceIdentity,
        *,
        stored_args_skip_target: bool,
        application_name: Optional[str],
        conn: Optional[sa.Connection] = None,
    ) -> DebounceResult:
        # The queue check reads the database, so it runs here: in a workflow this is inside
        # the bounce's step, and a replay returns the recorded outcome even if the queue was
        # since deleted.
        if (
            queue_name not in dbos._registry.internal_queue_map
            and dbos._sys_db.get_queue(queue_name, conn=conn) is None
        ):
            raise Exception(f"Invalid queue name provided to debouncer: {queue_name}")
        # Serialize new inputs with the workflow's format so a bounce stays consistent with the initial enqueue.
        fi = get_func_info(func)
        serialization_type = workflow_serialization_type(
            fi, object_class(fi, args) if stored_args_skip_target else None
        )
        # Like the initial enqueue, never store the instance or object a method runs on.
        stored_args = args[1:] if stored_args_skip_target else args
        inputs, serialization = serialize_args(
            stored_args, kwargs, serialization_type, dbos._serializer
        )
        delay_until_epoch_ms = int(time.time() * 1000 + debounce_period_sec * 1000)
        result: DebounceResult = dbos._sys_db.debounce_delayed_workflow(
            workflow_name=self.options["workflow_name"],
            queue_name=queue_name,
            deduplication_id=deduplication_id,
            delay_until_epoch_ms=delay_until_epoch_ms,
            inputs=inputs,
            serialization=serialization,
            application_name=application_name,
            identity=identity,
            conn=conn,
        )
        return result

    def debounce(
        self,
        debounce_key: str,
        debounce_period_sec: float,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> "WorkflowHandle[R]":
        from dbos._dbos import _get_dbos_instance

        dbos = _get_dbos_instance()

        start_options = get_workflow_start_options()

        # Capture a SetWorkflowID-pinned ID once, before the option checks: it is re-applied on every enqueue attempt (a lost dedup race consumes it before raising) and must not stay armed for the caller's next workflow when a bounce coalesces, a conflict raises, or an option check rejects.
        pinned = take_assigned_workflow_id()
        pinned_workflow_id = pinned.workflow_id if pinned is not None else None
        pinned_reuse_policy = pinned.reuse_policy if pinned is not None else None

        # The caller must not set a deduplication_id, duplication policy, reject reuse policy, delay, or priority.
        _reject_conflicting_options(
            has_deduplication_id=start_options.deduplication_id is not None,
            has_delay=start_options.delay_until_epoch_ms is not None,
            has_priority=start_options.priority is not None,
            has_return_existing=start_options.duplication_policy == "return-existing",
            has_reject_reuse_policy=pinned_reuse_policy == "reject",
        )

        # Resolve the queue the debounced workflow will run on.
        queue_name = self.options["queue_name"]
        if queue_name:
            # A handle by name reads no database state, so this adds no step; _bounce
            # checks the queue exists inside its step.
            queue: Queue = dbos._registry.internal_queue_map.get(queue_name) or Queue(
                queue_name,
                database_backed_queue=True,
                token=_INTERNAL_QUEUE_CONSTRUCTION,
            )
        else:
            queue = dbos._registry.get_internal_queue()

        # Resolve the workflow function so bounced inputs serialize identically.
        func = dbos._registry.workflow_info_map.get(self.options["workflow_name"])
        if func is None:
            raise Exception(
                f"Invalid workflow name provided to debouncer: {self.options['workflow_name']}"
            )

        # Where the workflow runs: the ambient partition key, and the instance or object passed first.
        fi = get_func_info(func)
        object_name, object_id = get_object_identity(fi, args)
        class_name = get_dbos_class_name(fi, func, args)
        identity: DebounceIdentity = {
            "queue_partition_key": start_options.queue_partition_key,
            "config_name": get_config_name(fi, func, args),
            "object_name": object_name,
            "object_id": object_id,
        }
        # Mirrors which workflows the initial enqueue stores without their first argument.
        skip_target = (class_name is not None and class_name != "") or (
            object_name is not None
        )
        deduplication_id = debounce_deduplication_id(
            self.options["workflow_name"], debounce_key, identity
        )
        timeout_sec = self.options["debounce_timeout_sec"]
        # One owner for the whole operation: the bounce scope, the conflict check, and the fresh enqueue must agree.
        target_app = (
            self.options["application_name"]
            if self.options["application_name"] is not None
            else dbos._sys_db.app_name
        )

        while True:
            # Try to extend an existing debounced workflow for this key first (hot path, sole coalescing mechanism).
            # In a workflow, the bounce runs via call_txn_as_step so it commits atomically with its step checkpoint: a crash can never commit one without the other, which on recovery would re-bounce work that already ran.
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            result: DebounceResult
            if step_ctx is not None and step_ctx.is_workflow():
                with EnterDBOSStepCtx(
                    {"name": "debounce_delayed_workflow"}, step_ctx
                ) as step:
                    result = dbos._sys_db.call_txn_as_step(
                        step.workflow_id,
                        step.curr_step_function_id,
                        "DBOS.debounce_delayed_workflow",
                        lambda c: self._bounce(
                            dbos,
                            func,
                            queue.name,
                            deduplication_id,
                            debounce_period_sec,
                            args,
                            kwargs,
                            identity,
                            stored_args_skip_target=skip_target,
                            application_name=target_app,
                            conn=c,
                        ),
                    )
            else:
                result = self._bounce(
                    dbos,
                    func,
                    queue.name,
                    deduplication_id,
                    debounce_period_sec,
                    args,
                    kwargs,
                    identity,
                    stored_args_skip_target=skip_target,
                    application_name=target_app,
                )
            action = _classify_bounce(result, self.options["workflow_name"], target_app)
            if action == "return":
                bounced_wfid = result["bounced_workflow_id"]
                assert bounced_wfid is not None
                return WorkflowHandlePolling(bounced_wfid, dbos)
            if action == "raise":
                assert result["holder_workflow_id"] is not None
                raise DBOSQueueDeduplicatedError(
                    result["holder_workflow_id"], queue.name, deduplication_id
                )
            if action == "retry":
                continue

            # action == "enqueue": key is free, create a fresh debounced workflow (these times are observed only on fresh creation; replay short-circuits through the checkpoint).
            now_ms = time.time() * 1000
            deadline_ms = int(now_ms + timeout_sec * 1000) if timeout_sec else None
            delay_until_ms = int(now_ms + debounce_period_sec * 1000)
            if deadline_ms is not None:
                delay_until_ms = min(delay_until_ms, deadline_ms)
            try:
                with (
                    # Re-apply the pinned ID for this attempt; queue.enqueue consumes it.
                    (
                        SetWorkflowID(pinned_workflow_id)
                        if pinned_workflow_id is not None
                        else nullcontext()
                    ),
                    SetWorkflowDebounce(
                        deduplication_id=deduplication_id,
                        delay_until_epoch_ms=delay_until_ms,
                        debounce_deadline_epoch_ms=deadline_ms,
                        application_name=self.options["application_name"],
                    ),
                ):
                    return queue.enqueue(func, *args, **kwargs)
            except (DBOSQueueDeduplicatedError, PortableWorkflowError) as e:
                # A concurrent debounce grabbed the key between bounce and enqueue; loop to bounce that workflow instead.
                # (Also catches the portable-serialization replay form of the dedup error; see _is_queue_deduplicated_error.)
                if not _is_queue_deduplicated_error(e):
                    raise
                continue

    async def debounce_async(
        self,
        debounce_key: str,
        debounce_period_sec: float,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> "WorkflowHandleAsync[R]":
        from dbos._dbos import _get_dbos_instance

        dbos = _get_dbos_instance()
        handle = await asyncio.to_thread(
            self.debounce, debounce_key, debounce_period_sec, *args, **kwargs
        )
        return WorkflowHandleAsyncPolling(handle.workflow_id, dbos)


class DebouncerClient:

    def __init__(
        self,
        client: DBOSClient,
        workflow_options: EnqueueOptions,
        *,
        debounce_timeout_sec: Optional[float] = None,
        queue: Optional[Union[Queue, str]] = None,
        application_name: Optional[str] = None,
    ):
        self.workflow_options = workflow_options
        self.debouncer_options: DebouncerOptions = {
            "debounce_timeout_sec": debounce_timeout_sec,
            "queue_name": _resolve_queue_name(queue),
            "workflow_name": workflow_options["workflow_name"],
            "application_name": application_name,
        }
        self.client = client

    def debounce(
        self, debounce_key: str, debounce_period_sec: float, *args: Any, **kwargs: Any
    ) -> "WorkflowHandle[R]":
        ctx = _client_step_context("debounce")
        workflow_id = self._debounce_step(
            ctx, debounce_key, debounce_period_sec, args, kwargs
        )
        return WorkflowHandleClientPolling[R](workflow_id, self.client._sys_db)

    def _debounce_step(
        self,
        parent: Optional[DBOSContext],
        debounce_key: str,
        debounce_period_sec: float,
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> str:
        """Debounce a workflow. From a workflow body, the debounce is a step of the calling
        workflow that records the debounced workflow as its child."""
        return self.client._run_child_step(
            parent,
            _DEBOUNCE_STEP,
            self.workflow_options.get("shard_key"),
            lambda: self._debounce_from(
                parent, debounce_key, debounce_period_sec, args, kwargs
            ),
        )

    def _debounce_from(
        self,
        parent: Optional[DBOSContext],
        debounce_key: str,
        debounce_period_sec: float,
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> str:
        # The workflow options must not set a deduplication_id, duplication policy, reject reuse policy, delay, or priority.
        _reject_conflicting_options(
            has_deduplication_id=self.workflow_options.get("deduplication_id")
            is not None,
            has_delay=self.workflow_options.get("delay_seconds") is not None,
            has_priority=self.workflow_options.get("priority") is not None,
            has_return_existing=self.workflow_options.get("duplication_policy")
            == "return-existing",
            has_reject_reuse_policy=self.workflow_options.get(
                "workflow_id_reuse_policy"
            )
            == "reject",
        )

        # Run on the debouncer's queue if one was given, else the queue named in the workflow options.
        queue_name = (
            self.debouncer_options["queue_name"] or self.workflow_options["queue_name"]
        )
        validate_object_options(
            self.workflow_options.get("object_name"),
            self.workflow_options.get("object_id"),
            self.workflow_options.get("class_name"),
            self.workflow_options.get("instance_name"),
        )
        identity: DebounceIdentity = {
            "queue_partition_key": self.workflow_options.get("queue_partition_key"),
            "config_name": self.workflow_options.get("instance_name"),
            "object_name": self.workflow_options.get("object_name"),
            "object_id": self.workflow_options.get("object_id"),
        }
        deduplication_id = debounce_deduplication_id(
            self.debouncer_options["workflow_name"], debounce_key, identity
        )
        timeout_sec = self.debouncer_options["debounce_timeout_sec"]
        # Same one-owner rule as Debouncer.debounce; the debouncer's target wins, then the workflow options', then the client's identity.
        target_app = self.debouncer_options["application_name"]
        if target_app is None:
            target_app = self.workflow_options.get("application_name")
        if target_app is None:
            target_app = self.client._sys_db.app_name
        serialization_type = self.workflow_options.get("serialization_type")

        workflow_id = self.workflow_options.get("workflow_id")
        if parent is not None:
            if workflow_id is None:
                workflow_id = _client_child_workflow_id(
                    parent, self.workflow_options.get("shard_key")
                )
            # This step started the workflow, then crashed before it was recorded. Bouncing again could overwrite a later debounce that now holds the key.
            if self.client._sys_db.is_workflow_created_by(
                workflow_id, _client_step_creator_xid(parent)
            ):
                return workflow_id

        while True:
            # Try to extend an existing debounced workflow for this key first, so the dedup key is the sole coalescing mechanism.
            inputs, serialization = serialize_args(
                args, kwargs, serialization_type, self.client._serializer
            )
            bounce_delay_ms = int(time.time() * 1000 + debounce_period_sec * 1000)
            result = self.client._sys_db.debounce_delayed_workflow(
                workflow_name=self.debouncer_options["workflow_name"],
                queue_name=queue_name,
                deduplication_id=deduplication_id,
                delay_until_epoch_ms=bounce_delay_ms,
                inputs=inputs,
                serialization=serialization,
                application_name=target_app,
                identity=identity,
            )
            action = _classify_bounce(
                result,
                self.debouncer_options["workflow_name"],
                target_app,
            )
            if action == "return":
                bounced_wfid = result["bounced_workflow_id"]
                assert bounced_wfid is not None
                return bounced_wfid
            if action == "raise":
                assert result["holder_workflow_id"] is not None
                raise DBOSQueueDeduplicatedError(
                    result["holder_workflow_id"], queue_name, deduplication_id
                )
            if action == "retry":
                continue

            # action == "enqueue": the key is free, so create a fresh debounced workflow.
            now_ms = int(time.time() * 1000)
            deadline_ms = int(now_ms + timeout_sec * 1000) if timeout_sec else None
            delay_sec = debounce_period_sec
            if deadline_ms is not None:
                delay_sec = min(delay_sec, max((deadline_ms - now_ms) / 1000.0, 0.0))
            options = cast(
                EnqueueOptions,
                {
                    **self.workflow_options,
                    "queue_name": queue_name,
                    "deduplication_id": deduplication_id,
                    "delay_seconds": delay_sec,
                    "application_name": target_app,
                    "workflow_id": workflow_id,
                },
            )
            try:
                # The debounce fields are not part of the public EnqueueOptions API, so pass them through the internal debounced-enqueue path.
                return self.client._enqueue_debounced(
                    parent, options, deadline_ms, *args, **kwargs
                )
            except DBOSQueueDeduplicatedError:
                # A concurrent debounce grabbed the key between bounce and enqueue; loop to bounce that workflow instead.
                continue

    async def debounce_async(
        self, debounce_key: str, debounce_period_sec: float, *args: Any, **kwargs: Any
    ) -> "WorkflowHandleAsync[R]":
        # Reserved here, not in the thread, so concurrent calls take their steps in call order.
        ctx = _client_step_context(None)
        workflow_id = await asyncio.to_thread(
            self._debounce_step, ctx, debounce_key, debounce_period_sec, args, kwargs
        )
        return WorkflowHandleClientAsyncPolling[R](workflow_id, self.client._sys_db)

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import os
import sys
import threading
import time
import weakref
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime
from logging import Logger
from types import FunctionType
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Awaitable,
    Callable,
    Coroutine,
    Dict,
    Generator,
    Generic,
    Iterable,
    List,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    Type,
    TypedDict,
    TypeVar,
    Union,
    cast,
    overload,
)
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from croniter import croniter

from dbos._serialization import (
    DefaultSerializer,
    Serializer,
    WorkflowSerializationFormat,
    deserialize_value,
    safe_deserialize_schedule_context,
    serialize_value,
)
from dbos._sys_db import SystemDatabase, WorkflowStatus
from dbos._utils import INTERNAL_QUEUE_NAME, GlobalParams, check_async, generate_uuid
from dbos._workflow_commands import (
    drop_rewound_datasource_checkpoints,
    fork_workflow,
    rewind_workflows,
    take_fork_workflow_id,
)

from ._classproperty import classproperty
from ._core import (
    DEFAULT_MAX_RETRY_INTERVAL_SECONDS,
    DEFAULT_POLLING_INTERVAL,
    ActiveWorkflowById,
    StepOptions,
    WorkflowHandleAsyncPolling,
    WorkflowHandlePolling,
    _CancellationWatcher,
    _validate_enqueue_only_options,
    close_stream,
    decorate_step,
    decorate_workflow,
    durable_retry_reserved_ids,
    enqueue_workflow_with_options,
    enqueue_workflow_with_options_async,
    normalize_step_options,
    read_stream,
    read_stream_async,
    read_stream_offset,
    read_stream_offset_async,
    record_sleep,
    record_sleep_suspend,
    result_suspend_hooks,
    run_step,
    run_step_async,
    send_bulk,
    set_event,
    start_workflow,
    start_workflow_async,
    suspend_hooks,
    write_stream,
)
from ._datasource import AsyncSQLAlchemyDatasource, SQLAlchemyDatasource
from ._durable_object import DurableObject, _durable_object_info
from ._enqueue_options import EnqueueOptions
from ._migration import get_dbos_schema_permissions_sql
from ._pg_driver import create_postgres_engine, postgres_url
from ._queue import (
    _INTERNAL_QUEUE_CONSTRUCTION,
    Queue,
    QueueConflictResolution,
    QueueRateLimit,
    log_queue,
    queue_thread,
)
from ._recovery import recover_executor_workflows, startup_recovery_thread
from ._registrations import (
    DBOS_CLASS_MARKER_ATTR,
    DEFAULT_MAX_RECOVERY_ATTEMPTS,
    DURABLE_OBJECT_INFO_ATTR,
    DURABLE_OBJECT_SERIALIZATION_ATTR,
    DBOSClassInfo,
    DBOSFuncType,
    DurableObjectInfo,
    ValidateArgsCallable,
    _class_fqn,
    get_dbos_func_name,
    get_func_info,
    get_or_create_class_info,
)
from ._roles import default_required_roles, required_roles
from ._scheduler import (
    ScheduledWorkflow,
    backfill_schedule,
    check_schedule_partition,
    dynamic_scheduler_loop,
    schedule_shard_key,
    trigger_schedule,
)
from ._sys_db import (
    _SHARDED_RESET_REFUSED,
    DEFAULT_NOTIFICATION_COALESCE_SEC,
    GetEventWorkflowContext,
    SendMessage,
    StepInfo,
    SystemDatabase,
    VersionInfo,
    WorkflowSchedule,
    WorkflowStatus,
    db_retry,
)
from ._tracer import DBOSTracer, dbos_tracer

if TYPE_CHECKING:
    from ._kafka import (
        KafkaConsumerRegistration,
        KafkaOrdering,
        _KafkaConsumerWorkflow,
    )
    from opentelemetry.trace import Span

from typing import ParamSpec

from . import _enterprise
from ._auto_upgrade import AutoUpgradeThread
from ._context import (
    DBOSContext,
    EnterDBOSStepCtx,
    StepStatus,
    TracedAttributes,
    assert_current_dbos_context,
    get_authentication,
    get_local_dbos_context,
    get_workflow_start_options,
    refuse_in_workflow_body,
    set_current_authentication,
    snapshot_step_context,
)
from ._dbos_config import (
    ConfigFile,
    DBOSConfig,
    overwrite_config,
    process_config,
    translate_dbos_config_to_config_file,
)
from ._enterprise import AlertHandler, Archiver, ConductorThread, ExternalStorage
from ._error import (
    DBOSException,
    DBOSExternalStoreNotConfiguredError,
    DBOSInitializationError,
    DBOSNonExistentWorkflowError,
    DBOSPatchNondeterminismError,
)
from ._event_loop import BackgroundEventLoop
from ._external_storage import (
    ExternalObjectRef,
    ExternalStore,
    check_external_stores,
)
from ._logger import (
    add_otlp_to_all_loggers,
    add_transformer_to_all_loggers,
    config_logger,
    dbos_logger,
    init_logger,
    teardown_logger,
)
from ._shard_keys import bind_shard_keys
from ._workflow_archive import WorkflowArchive, read_archived_workflow
from ._workflow_commands import (
    BACKGROUND_JOBS_THREAD_NAME,
    BackgroundLease,
    background_jobs_thread,
    delete_workflow,
    get_workflow,
)

# Most DBOS functions are just any callable F, so decorators / wrappers work on F
# There are cases where the parameters P and return value R should be separate
#   Such as for start_workflow, which will return WorkflowHandle[R]
#   In those cases, use something like Workflow[P,R]
F = TypeVar("F", bound=Callable[..., Any])

P = ParamSpec("P")  # A generic type for workflow parameters
R = TypeVar("R", covariant=True)  # A generic type for workflow return values

T = TypeVar("T")


_dbos_global_instance: Optional[DBOS] = None
_dbos_global_registry: Optional[DBOSRegistry] = None


def _refuse_durable_objects_if_sharded(dbos: "DBOS") -> None:
    if dbos._sys_db.sharded:
        raise DBOSInitializationError(
            "Durable objects are not supported on a sharded system database"
        )


def _get_dbos_instance() -> DBOS:
    global _dbos_global_instance
    if _dbos_global_instance is not None:
        return _dbos_global_instance
    raise DBOSException("No DBOS was created yet")


def _get_or_create_dbos_registry() -> DBOSRegistry:
    # Currently get / init the global registry
    global _dbos_global_registry
    if _dbos_global_registry is None:
        _dbos_global_registry = DBOSRegistry()
    return _dbos_global_registry


def _external_object_owner(
    ctx: Optional[DBOSContext],
    owner_workflow_id: Optional[str],
    shard_key: Optional[str],
) -> str:
    owner = owner_workflow_id
    if owner is None:
        if ctx is None or not ctx.is_within_workflow():
            raise DBOSException(
                "store_external_object called outside a workflow requires an owner_workflow_id"
            )
        owner = ctx.workflow_id
    # Another key would hide the object from its owner, so GC would collect it while the owner lives.
    if (
        ctx is not None
        and ctx.is_within_workflow()
        and owner == ctx.workflow_id
        and ctx.shard_key is not None
        and shard_key is not None
        and shard_key != ctx.shard_key
    ):
        raise DBOSException(
            f"store_external_object's shard_key {shard_key!r} differs from workflow {owner}'s shard key {ctx.shard_key!r}"
        )
    return owner


def _external_object_serialization(
    ctx: Optional[DBOSContext],
    serialization_type: Optional[WorkflowSerializationFormat],
) -> Optional[WorkflowSerializationFormat]:
    # Like send and set_event, the default follows the current workflow's format.
    if (
        serialization_type is None
        or serialization_type == WorkflowSerializationFormat.DEFAULT
    ) and ctx is not None:
        return ctx.serialization_type
    return serialization_type


def _refuse_load_in_workflow(fn: str) -> None:
    # A load is I/O, so it belongs in a step's retries and checkpointed errors, not a workflow body.
    ctx = get_local_dbos_context()
    if ctx is not None and ctx.is_workflow():
        raise DBOSException(
            f"{fn}() may not be called from a workflow. Call it from a step and use the "
            "value there: a step's return value is checkpointed, so return only a small result."
        )


def _retried_as_step(
    sys_db: SystemDatabase, step_ctx: Optional[DBOSContext], fn: Callable[[], T]
) -> Callable[[], T]:
    """Retry fn's transient database errors when it runs as a workflow step, whose
    recorded error a replay would re-raise forever. Other callers fail fast."""
    if step_ctx is not None and step_ctx.is_workflow():
        return db_retry(sys_db=sys_db)(fn)
    return fn


# The workflow a management call is made from, in its body or one of its steps; None outside any.
def _calling_workflow_id(step_ctx: Optional[DBOSContext]) -> Optional[str]:
    if step_ctx is None or not step_ctx.is_within_workflow():
        return None
    return step_ctx.workflow_id


# Run a management write, as a step whose record commits in its transaction when called from a workflow body.
def _write_as_step(
    step_ctx: Optional[DBOSContext],
    function_name: str,
    op: Callable[[Optional[sa.Connection]], T],
    *,
    before: Optional[Callable[[], None]] = None,
) -> T:
    sys_db = _get_dbos_instance()._sys_db

    def standalone() -> T:
        if before is not None:
            before()
        return op(None)

    if step_ctx is None or not step_ctx.is_workflow():
        return standalone()
    if sys_db.sharded:
        # One transaction cannot span shard keys, so the step is recorded in its own;
        # retried whole, as a transient failure must not become the recorded answer.
        return sys_db.call_function_as_step(
            db_retry(sys_db=sys_db)(standalone), function_name, step_ctx
        )
    with EnterDBOSStepCtx({"name": function_name}, step_ctx, traced=False) as step:
        return sys_db.call_txn_as_step(
            step.workflow_id,
            step.curr_step_function_id,
            function_name,
            op,
            before=before,
        )


RegisteredJob = Tuple[
    threading.Event, Callable[..., Any], Tuple[Any, ...], dict[str, Any]
]


class DBOSRegistry:
    def __init__(self) -> None:
        self.workflow_info_map: dict[str, Callable[..., Any]] = {}
        self.class_info_map: dict[str, type] = {}
        self.instance_info_map: dict[str, object] = {}
        # Durable object classes by object name; their own namespace, separate from class_info_map.
        self.durable_object_map: dict[str, type] = {}
        # DBOS's own in-memory queues (the internal queue, the Kafka queues).
        # User queues are database-backed and live in the queues table.
        self.internal_queue_map: dict[str, Queue] = {}
        self.pollers: list[RegisteredJob] = []
        self.dbos: Optional[DBOS] = None
        # Kafka consumer registrations, for cross-consumer validation
        self.kafka_registrations: list[KafkaConsumerRegistration] = []
        # Polling interval for the internal Kafka queues, from DBOSConfig; None keeps the Queue default.
        self.kafka_queue_polling_interval_sec: Optional[float] = None
        # Every datasource constructed in this process, so a rewind can drop the
        # checkpoints they hold outside the system database.
        self.datasources: list[
            Union["SQLAlchemyDatasource", "AsyncSQLAlchemyDatasource"]
        ] = []

    def register_datasource(
        self, ds: Union["SQLAlchemyDatasource", "AsyncSQLAlchemyDatasource"]
    ) -> None:
        if self.dbos is not None and self.dbos._launched:
            raise DBOSException("Datasources must be created before DBOS.launch()")
        self.datasources.append(ds)

    def register_wf_function(self, name: str, wrapped_func: F) -> None:
        if name in self.workflow_info_map:
            # Error if a workflow is registered with the same name in different modules.
            if not name.startswith("<temp>."):

                def code_origin(fn: Any) -> Optional[Tuple[str, str]]:
                    """Where a function came from, as (module, real source path)."""
                    try:
                        fn = inspect.unwrap(fn)
                    except ValueError:
                        return None
                    code = getattr(fn, "__code__", None)
                    module = getattr(fn, "__module__", None)
                    if code is None or module is None:
                        return None
                    return (module, os.path.realpath(code.co_filename))

                previous = code_origin(self.workflow_info_map.get(name))
                current = code_origin(wrapped_func)
                if (
                    previous is not None
                    and current is not None
                    and previous[0] != current[0]
                    and previous[1] != current[1]
                ):
                    raise DBOSException(
                        f"Operation (Name: {name}) is registered by two different "
                        f"functions, {previous[0]} at {previous[1]} and "
                        f"{current[0]} at {current[1]}."
                    )
            # Remove the `<temp>` prefix from the function name to avoid confusion
            truncated_name = name.replace("<temp>.", "")
            dbos_logger.warning(
                f"Duplicate registration of function '{truncated_name}'. A function named '{truncated_name}' has already been registered with DBOS. All functions registered with DBOS must have unique names."
            )
        self.workflow_info_map[name] = wrapped_func

    def register_class(self, cls: type, ci: DBOSClassInfo) -> None:
        class_name = _class_fqn(cls)
        if class_name in self.class_info_map:
            if self.class_info_map[class_name] is not cls:
                raise Exception(f"Duplicate type registration for class '{class_name}'")
        else:
            self.class_info_map[class_name] = cls

    def create_class_info(
        self, cls: Type[T], class_name: Optional[str] = None
    ) -> Type[T]:
        ci = get_or_create_class_info(cls, class_name)
        self.register_class(cls, ci)
        return cls

    def register_durable_object(
        self,
        cls: Type[T],
        name: str,
        serialization_type: Optional[WorkflowSerializationFormat] = None,
    ) -> Type[T]:
        if not isinstance(name, str) or name == "":
            raise DBOSException("A durable object name must be a non-empty string")
        if serialization_type is not None:
            try:
                serialization_type = WorkflowSerializationFormat(serialization_type)
            except ValueError:
                raise DBOSException(
                    f"Durable object {name} has an invalid serialization_type {serialization_type!r}"
                ) from None
        if not (isinstance(cls, type) and issubclass(cls, DurableObject)):
            raise DBOSException(
                f"@DBOS.durable_object can only decorate a DurableObject subclass, not {cls!r}"
            )
        if issubclass(cls, DBOSConfiguredInstance):
            raise DBOSException(
                f"Durable object {name} cannot also be a DBOSConfiguredInstance"
            )
        if DBOS_CLASS_MARKER_ATTR in cls.__dict__:
            raise DBOSException(
                f"Durable object {name} cannot also be decorated with @DBOS.dbos_class"
            )
        if _durable_object_info(cls) is not None:
            raise DBOSException(
                f"Class {cls.__qualname__} is already registered as a durable object"
            )
        if name in self.durable_object_map:
            raise DBOSException(f"Duplicate registration of durable object '{name}'")

        def is_static_workflow(attribute: Any) -> bool:
            return isinstance(
                attribute, (staticmethod, classmethod)
            ) and self._is_workflow(attribute.__func__)

        # Every check runs before any tagging, so a refused class leaves no method marked as an object method.
        # An undecorated base's workflows would run without their object; steps need none.
        for base in cls.__mro__[1:]:
            if base is DurableObject or _durable_object_info(base) is not None:
                continue
            for attr_name, attribute in base.__dict__.items():
                if isinstance(attribute, FunctionType) and self._is_workflow(attribute):
                    raise DBOSException(
                        f"Durable object {name} inherits workflow {base.__qualname__}.{attr_name} "
                        f"from a class that is not a durable object: decorate {base.__qualname__} "
                        "with @DBOS.durable_object(...) too"
                    )
                if is_static_workflow(attribute):
                    raise DBOSException(
                        f"Durable object {name} inherits workflow {base.__qualname__}.{attr_name}, "
                        "which must be an instance method to be a workflow"
                    )
        # Static and class-method steps need no object; such workflows would run without theirs.
        for attr_name, attribute in cls.__dict__.items():
            # A consumer runs its workflow without an object, so it would drop every message.
            func_name = getattr(attribute, "dbos_function_name", None)
            consumers = [
                reg
                for reg in self.kafka_registrations
                if isinstance(attribute, FunctionType) and reg.func_name == func_name
            ]
            if consumers:
                # The method's decorators already registered, and maybe started, its consumers: stop them too.
                for reg in consumers:
                    reg.stop_event.set()
                    self.kafka_registrations.remove(reg)
                raise DBOSException(
                    f"Durable object {name} method {attr_name} is a Kafka consumer, which would run it "
                    "without its object; consume with a plain workflow that calls the object"
                )
            if is_static_workflow(attribute):
                raise DBOSException(
                    f"Durable object {name} method {attr_name} must be an instance "
                    "method to be a workflow"
                )
        if self.dbos is not None and self.dbos._launched:
            _refuse_durable_objects_if_sharded(self.dbos)

        info = DurableObjectInfo(object_name=name)
        # Unset inherits the nearest registered base's format.
        if (
            serialization_type is not None
            and serialization_type != WorkflowSerializationFormat.DEFAULT
        ):
            setattr(cls, DURABLE_OBJECT_SERIALIZATION_ATTR, serialization_type)
        for attribute in cls.__dict__.values():
            if not isinstance(attribute, FunctionType):
                continue
            fi = get_func_info(attribute)
            if fi is None:
                continue
            fi.durable_object = info
            fi.func_type = DBOSFuncType.Instance
        setattr(cls, DURABLE_OBJECT_INFO_ATTR, info)
        self.durable_object_map[name] = cls
        return cls

    def _is_workflow(self, func: Callable[..., Any]) -> bool:
        """Whether func, or a function it wraps, is a registered workflow; steps register under <temp>. names."""
        name = getattr(func, "dbos_function_name", None)
        registered = self.workflow_info_map.get(name) if name is not None else None
        wrapped: Any = func
        while wrapped is not None:
            if wrapped is registered:
                return True
            wrapped = getattr(wrapped, "__wrapped__", None)
        return False

    def register_poller(
        self, evt: threading.Event, func: Callable[..., Any], *args: Any, **kwargs: Any
    ) -> None:
        if self.dbos and self.dbos._launched:
            # Run on a tracked daemon thread (like the pre-launch pollers), not the
            # executor, so destroy() joins it and the consumer doesn't leak between runs.
            self.dbos.background_thread_stop_events.append(evt)
            poller_thread = threading.Thread(
                target=func, args=args, kwargs=kwargs, daemon=True
            )
            poller_thread.start()
            self.dbos._background_threads.append(poller_thread)
        else:
            self.pollers.append((evt, func, args, kwargs))

    def register_instance(self, inst: object) -> None:
        config_name = getattr(inst, "config_name")
        class_name = _class_fqn(inst.__class__)
        if self.dbos and self.dbos._launched:
            dbos_logger.warning(
                f"Configured instance {config_name} of class {class_name} was registered after DBOS was launched. This may cause errors during workflow recovery. All configured instances should be instantiated before DBOS is launched."
            )
        fn = f"{class_name}/{config_name}"
        if fn in self.instance_info_map:
            if self.instance_info_map[fn] is not inst:
                raise Exception(
                    f"Duplicate instance registration for class '{class_name}' instance '{config_name}'"
                )
        else:
            self.instance_info_map[fn] = inst

    def auto_upgradable_workflows(self, default: bool) -> List[str]:
        """
        Names of registered workflows eligible for auto-upgrade.
        When default is set to true (passed via the DBOS class configuration), all workflows are considered
        Except if they explicitly opted out.
        When default is false, only opt-in workflows are considered
        """
        names: List[str] = []
        for name, wf in self.workflow_info_map.items():
            fi = get_func_info(wf)
            flag = fi.auto_upgrade if fi is not None else None
            if flag is True or (flag is None and default):
                names.append(name)
        return names

    def compute_app_version(self, app_name: str) -> str:
        """
        An application's version is computed from a hash of the source of its workflows.
        This is guaranteed to be stable given identical source code because it uses an MD5 hash
        and because it iterates through the workflows in sorted order.
        This way, if the app's workflows are updated (which would break recovery), its version changes.
        App version can be manually set through the application_version field in DBOSConfig.
        The application name is hashed in too, so peers built from one source do not collide.
        """
        hasher = hashlib.md5()
        try:
            sources = sorted(
                [inspect.getsource(wf) for wf in self.workflow_info_map.values()]
            )
        except Exception:
            dbos_logger.warning(
                "Could not get workflow source code to compute an application version, defaulting application version to 'DEFAULT_VERSION-<app name>'. Set a custom version through the 'application_version' field in DBOSConfig"
            )
            # Suffixed, so peers sharing a system database do not all fall back onto one name.
            return f"DEFAULT_VERSION-{app_name}"
        # Different DBOS versions should produce different app versions
        sources.append(GlobalParams.dbos_version)
        sources.append(app_name)
        for source in sources:
            hasher.update(source.encode("utf-8"))
        return hasher.hexdigest()

    def _register_internal_queue(self, name: str, **limits: Any) -> Queue:
        """Get or create a DBOS-internal, in-memory queue. Internal only: user
        queues are database-backed, registered with DBOS.register_queue."""
        queue = self.internal_queue_map.get(name)
        if queue is None:
            queue = Queue(name, token=_INTERNAL_QUEUE_CONSTRUCTION, **limits)
            self.internal_queue_map[name] = queue
        return queue

    def internal_queues(self) -> list[Queue]:
        """DBOS's own queues: the internal queue plus the Kafka queues this
        process's consumers need."""
        # Snapshot: a consumer registered after launch may add to the map.
        return list(self.internal_queue_map.values())

    def get_internal_queue(self) -> Queue:
        """
        Get or create the internal queue used for the DBOS scheduler, for Kafka, and for
        programmatic resuming and restarting of workflows.
        """
        return self._register_internal_queue(INTERNAL_QUEUE_NAME)


class ScheduleInput(TypedDict, total=False):
    schedule_name: str
    workflow_fn: Union[
        Callable[[datetime, Any], None],
        Callable[[datetime, Any], Coroutine[Any, Any, None]],
    ]
    schedule: str
    context: Any
    automatic_backfill: bool
    cron_timezone: Optional[str]
    queue_name: Optional[str]
    # Shard key the schedule's workflows run under; required on a sharded system database.
    shard_key: Optional[str]
    # Partition key the schedule's runs are enqueued under; requires queue_name.
    queue_partition_key: Optional[str]


def _schedule_target(
    dbos: "DBOS", workflow_fn: Callable[..., Any]
) -> Tuple[str, Optional[str], Optional[str], Optional[str]]:
    """A scheduled function's workflow name, class name, and durable object name and ID."""
    workflow_name = get_dbos_func_name(workflow_fn)
    if workflow_name not in dbos._registry.workflow_info_map:
        raise DBOSException(f"Workflow function '{workflow_name}' is not registered")
    fi = get_func_info(workflow_fn)
    if fi is not None and fi.durable_object is not None:
        target = getattr(workflow_fn, "__self__", None)
        if not isinstance(target, DurableObject):
            raise DBOSException(
                f"Durable object method '{workflow_name}' must be scheduled on an object, "
                "as Cls.ref(object_id).method"
            )
        return workflow_name, None, target.object_name, target.object_id
    if fi and fi.func_type == DBOSFuncType.Instance:
        raise DBOSException(
            "Configured instance methods cannot be used as scheduled workflows"
        )
    workflow_class_name = (
        fi.class_info.registered_name
        if fi and fi.class_info and fi.func_type == DBOSFuncType.Class
        else None
    )
    return workflow_name, workflow_class_name, None, None


def _reserved_step_ids(dbos_step_options: Optional[StepOptions]) -> int:
    options = normalize_step_options(dbos_step_options)
    return durable_retry_reserved_ids(
        options["durable_retries"], options["max_attempts"]
    )


class StepReservation:
    """A step ID drawn by `DBOS.reserve_step`, run exactly once later with `run` or `run_async`.
    It must run in the workflow that reserved it; a reservation that never runs leaves a gap in the step IDs.
    """

    def __init__(self, step_ctx: DBOSContext) -> None:
        self._step_ctx = step_ctx
        self._used = False

    @property
    def step_id(self) -> int:
        """The reserved step ID."""
        return self._step_ctx.function_id

    def _claim(self, dbos_step_options: Optional[StepOptions]) -> None:
        if (dbos_step_options or {}).get("durable_retries"):
            raise DBOSException(
                "A step reservation holds a single step ID, so it cannot run a step with durable_retries"
            )
        if self._used:
            raise DBOSException("A step reservation can only be run once")
        step_ctx = self._step_ctx
        ctx = get_local_dbos_context()
        if (
            ctx is None
            or not ctx.is_workflow()
            or ctx.workflow_id != step_ctx.workflow_id
        ):
            raise DBOSException(
                f"Step {step_ctx.function_id} was reserved in workflow {step_ctx.workflow_id} "
                "and must be run from that workflow, outside any step"
            )
        self._used = True

    @overload
    def run(
        self,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    @overload
    def run(
        self,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    def run(
        self,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, Coroutine[Any, Any, R]] | Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R:
        """Invoke a step function at the reserved step ID and checkpoint its result."""
        check_async("run")
        self._claim(dbos_step_options)
        return run_step(
            _get_dbos_instance(),
            self._step_ctx,
            func,
            dbos_step_options or {},
            args,
            kwargs,
        )

    @overload
    async def run_async(
        self,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    @overload
    async def run_async(
        self,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    async def run_async(
        self,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, Coroutine[Any, Any, R]] | Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R:
        """Invoke a step function on the event loop at the reserved step ID and checkpoint its result."""
        self._claim(dbos_step_options)
        await DBOS._configure_asyncio_thread_pool()
        return await run_step_async(
            _get_dbos_instance(),
            self._step_ctx,
            func,
            dbos_step_options or {},
            args,
            kwargs,
        )


class _SharedExecutor(ThreadPoolExecutor):
    """
    Default executor for event loops DBOS doesn't own.

    It runs work on the DBOS executor but ignores shutdown(). asyncio.run()
    shuts down its loop's default executor on exit, and that must not shut
    down the DBOS executor.
    """

    def __init__(self, executor: ThreadPoolExecutor) -> None:
        # submit() is overridden, so this pool never starts a thread
        super().__init__(max_workers=1)
        self.executor = executor

    def submit(
        self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
    ) -> Future[T]:
        return self.executor.submit(fn, *args, **kwargs)

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        pass


class DBOS:
    """
    Main access class for DBOS functionality.

    `DBOS` contains functions and properties for:
    1. Decorating classes, workflows, and steps
    2. Starting workflow functions
    3. Retrieving workflow status information
    4. Interacting with workflows via events and messages
    5. Accessing context, including the current user, SQL session, logger, and tracer

    """

    ### Lifecycles ###
    # We provide a singleton, created / accessed as `DBOS(args)`
    #  Access to the the singleton, or current context, via `DBOS.<thing>`
    #
    # If a DBOS decorator is used before there is a DBOS, the information gets
    #  put in _dbos_global_registry.  When the DBOS is finally created, it will
    #  get picked up.  Information can be added later.
    #
    # If an application wants to control lifecycle of DBOS via singleton:
    #  Create DBOS with `DBOS()`
    #   Use DBOS or the instance returned from DBOS()
    #  DBOS.destroy() to get rid of it so that DBOS() returns a new one

    def __new__(
        cls: Type[DBOS],
        *,
        config: DBOSConfig,
        conductor_url: Optional[str] = None,
        conductor_key: Optional[str] = None,
    ) -> DBOS:
        global _dbos_global_instance
        global _dbos_global_registry
        if _dbos_global_instance is None:
            _dbos_global_instance = super().__new__(cls)
            try:
                _dbos_global_instance.__init__(config=config, conductor_url=conductor_url, conductor_key=conductor_key)  # type: ignore
            except BaseException:
                # A half-built instance can be neither destroyed nor reused.
                _dbos_global_instance = None
                raise
        return _dbos_global_instance

    @classmethod
    def destroy(
        cls,
        *,
        destroy_registry: bool = False,
        workflow_completion_timeout_sec: int = 0,
    ) -> None:
        global _dbos_global_instance
        if _dbos_global_instance is not None:
            _dbos_global_instance._destroy(
                workflow_completion_timeout_sec=workflow_completion_timeout_sec,
            )
        _dbos_global_instance = None
        if destroy_registry:
            global _dbos_global_registry
            _dbos_global_registry = None
        dbos_logger.info("DBOS successfully shut down")
        # Detached after the final log so it is still exported.
        teardown_logger()

    def __init__(
        self,
        *,
        config: DBOSConfig,
        conductor_url: Optional[str] = None,
        conductor_key: Optional[str] = None,
    ) -> None:
        if hasattr(self, "_initialized") and self._initialized:
            return

        # DBOS Cloud always uses Conductor. Checked before any state exists, so a missing package fails cleanly.
        key = config.get("conductor_key") or conductor_key
        # Every enterprise feature requires Conductor to report the org entitled to it.
        features = _enterprise.enabled_features(config)
        if config.get("sharding"):
            # Auto-upgrade is disabled on a sharded system database, so it needs no entitlement.
            features = [f for f in features if f is not _enterprise.AUTO_UPGRADE]
        _enterprise.require_enterprise(
            features,
            enterprise_key=config.get("transact_enterprise_key"),
            conductor_key=key,
            conductor_url=config.get("conductor_url") or conductor_url,
        )
        if GlobalParams.dbos_cloud or key is not None:
            _enterprise.load()
        elif features:
            _enterprise.load(features[0].description)

        self._initialized: bool = True

        self._launched: bool = False
        self._sys_db_field: Optional[SystemDatabase] = None
        self._registry: DBOSRegistry = _get_or_create_dbos_registry()
        self._registry.dbos = self
        self._listening_queues: Optional[List[str]] = None
        self._queue_wake_events: Dict[str, threading.Event] = {}
        # Stop background threads (queue thread, pollers like the scheduler and Kafka, etc.)
        self.background_thread_stop_events: List[threading.Event] = []
        self._executor_field: Optional[ThreadPoolExecutor] = None
        self._shared_executor_field: Optional[_SharedExecutor] = None
        self._background_threads: List[threading.Thread] = []
        # Set after the shutdown drain, so timeouts and schedules still fire while workflows finish.
        self._background_jobs_stop_event = threading.Event()
        # Held while this process holds the background-jobs lock; the scheduler fires only then.
        self._background_lease = BackgroundLease()
        # Strong references to running async workflow tasks: the event loop
        # only keeps weak references, so without these a garbage-collection
        # pass can destroy a pending workflow task mid-execution (#710).
        # Entries remove themselves on completion via done-callback.
        self._workflow_tasks: set["asyncio.Task[Any]"] = set()
        # One preemptible-step cancellation watcher per event loop.
        self._cancellation_watchers: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, _CancellationWatcher
        ] = weakref.WeakKeyDictionary()
        self.conductor_url: Optional[str] = conductor_url
        if config.get("conductor_url"):
            self.conductor_url = config.get("conductor_url")
        self.conductor_key: Optional[str] = conductor_key
        if config.get("conductor_key"):
            self.conductor_key = config.get("conductor_key")
        self.transact_enterprise_key: Optional[str] = config.get(
            "transact_enterprise_key"
        )
        self.enable_patching = config.get("enable_patching") == True
        self.conductor_websocket: Optional[ConductorThread] = None
        self._auto_upgrade: bool = config.get("auto_upgrade") == True
        self.auto_upgrader: Optional[AutoUpgradeThread] = None
        self._background_event_loop: BackgroundEventLoop = BackgroundEventLoop()
        self._active_workflows_set: ActiveWorkflowById = ActiveWorkflowById()
        self._alert_handler: Optional[AlertHandler] = None
        serializer = config.get("serializer")
        self._serializer: Serializer = serializer if serializer else DefaultSerializer()
        self._external_stores: List[ExternalStore] = check_external_stores(
            config.get("external_stores")
        )
        self._external_storage_field: Optional[ExternalStorage] = None
        self._workflow_archive: Optional[WorkflowArchive] = config.get(
            "workflow_archive"
        )
        self._archiver: Optional[Archiver] = None
        self._conductor_executor_metadata: Optional[Dict[str, Any]] = config.get(
            "conductor_executor_metadata"
        )
        if self._conductor_executor_metadata is not None:
            try:
                json.dumps(self._conductor_executor_metadata)
            except Exception as e:
                raise DBOSException(
                    f"conductor_executor_metadata must be JSON-serializable: {e}"
                )
        self._conductor_metadata_only_mode = (
            config.get("conductor_metadata_only_mode") == True
        )

        # Reset global configuration. If reconfigured, it is set at launch.
        GlobalParams.app_version = os.environ.get("DBOS__APPVERSION", "")
        GlobalParams.executor_id = os.environ.get("DBOS__VMID") or "local"
        # In DBOS Cloud, instead use the values supplied through environment variables.
        if not GlobalParams.dbos_cloud:
            if self.enable_patching:
                GlobalParams.app_version = "PATCHING_ENABLED"
            if (
                "application_version" in config
                and config["application_version"] is not None
            ):
                GlobalParams.app_version = config["application_version"]
            if "executor_id" in config and config["executor_id"] is not None:
                GlobalParams.executor_id = config["executor_id"]

        init_logger()
        if self.enable_patching:
            dbos_logger.warning(
                "enable_patching is deprecated and will be removed in a future release. "
                "DBOS.patch and DBOS.deprecate_patch no longer require it. "
                "To keep every deployment on one application version, as the flag does, set application_version explicitly."
            )

        # Translate user provided config to an internal format
        unvalidated_config = translate_dbos_config_to_config_file(config)
        if GlobalParams.dbos_cloud:
            unvalidated_config = overwrite_config(unvalidated_config)

        if unvalidated_config is not None:
            self._config: ConfigFile = process_config(data=unvalidated_config)
        else:
            raise ValueError("No valid configuration was loaded.")

        # Read now so consumers registered after this point create their queues with it.
        self._registry.kafka_queue_polling_interval_sec = self._config.get(
            "runtimeConfig", {}
        ).get("kafka_queue_polling_interval_sec")

        config_logger(self._config)
        dbos_tracer.config(self._config)
        dbos_logger.info(f"Initializing DBOS (v{GlobalParams.dbos_version})")

        for handler in dbos_logger.handlers:
            handler.flush()

    @property
    def _executor(self) -> ThreadPoolExecutor:
        if self._executor_field is None:
            raise DBOSException("Executor accessed before DBOS was launched")
        rv: ThreadPoolExecutor = self._executor_field
        return rv

    def _external_storage(self) -> ExternalStorage:
        if not self._external_stores:
            raise DBOSExternalStoreNotConfiguredError(None, [])
        if self._external_storage_field is None:
            raise DBOSException("External objects used before DBOS was launched")
        return self._external_storage_field

    @property
    def _sys_db(self) -> SystemDatabase:
        if self._sys_db_field is None:
            raise DBOSException("System database accessed before DBOS was launched")
        rv: SystemDatabase = self._sys_db_field
        return rv

    @staticmethod
    def migrate(
        system_database_url: str,
        *,
        schema: str = "dbos",
        application_role: Optional[str] = None,
        sharding: bool = False,
    ) -> None:
        """Create or migrate the system database with a privileged role, optionally
        granting application_role access to the system schema.

        Cannot be called from a workflow body; call it from a step instead.
        Raises if the migration lock can't be acquired within the timeout."""
        # Migration is a database side effect, so it belongs in a step, not a workflow body.
        refuse_in_workflow_body("DBOS.migrate")
        is_sqlite = system_database_url.startswith("sqlite")
        if is_sqlite and application_role:
            raise DBOSException(
                "application_role is only supported for Postgres system databases"
            )
        sys_db = SystemDatabase.create(
            system_database_url=system_database_url,
            engine_kwargs={"pool_timeout": 30, "max_overflow": 0, "pool_size": 2},
            engine=None,
            schema=schema,
            serializer=DefaultSerializer(),
            executor_id=None,
            sharding=sharding,
        )
        try:
            sys_db.run_migrations(fail_on_lock_timeout=True)
        finally:
            sys_db.destroy()
        if not application_role:
            return
        url = postgres_url(system_database_url)
        dbos_logger.info(
            f"Granting permissions for the {schema} schema to {application_role} in database {url}"
        )
        engine = create_postgres_engine(url)
        try:
            with engine.connect().execution_options(
                isolation_level="AUTOCOMMIT"
            ) as conn:
                for sql in get_dbos_schema_permissions_sql(schema, application_role):
                    dbos_logger.info(sql)
                    conn.execute(sa.text(sql))
        finally:
            engine.dispose()

    @classmethod
    def launch(cls) -> None:
        if _dbos_global_instance is None:
            raise DBOSException(
                "DBOS.launch() was called without a DBOS instance. Construct DBOS(config=...) first; DBOS.destroy() discards the instance."
            )
        _dbos_global_instance._launch()

    def _launch(self) -> None:
        try:
            if self._launched:
                dbos_logger.warning(f"DBOS was already launched")
                return
            self._launched = True
            GlobalParams.app_name = self._config["name"]
            if GlobalParams.app_version == "":
                GlobalParams.app_version = self._registry.compute_app_version(
                    GlobalParams.app_name
                )
            if self.conductor_key is not None and not GlobalParams.dbos_cloud:
                GlobalParams.executor_id = generate_uuid()
            dbos_logger.info(f"Executor ID: {GlobalParams.executor_id}")
            dbos_logger.info(f"Application version: {GlobalParams.app_version}")
            dbos_logger.info(f"Application name: {GlobalParams.app_name}")

            max_executor_threads = (
                self._config.get("runtimeConfig", {}).get("max_executor_threads")
                or sys.maxsize
            )
            self._executor_field = ThreadPoolExecutor(
                max_workers=max_executor_threads, thread_name_prefix="dbos-executor-"
            )

            self._background_event_loop.start(self._executor_field)
            assert self._config["database"]["sys_db_engine_kwargs"] is not None
            # Get the schema configuration, use "dbos" as default
            schema = self._config.get("dbos_system_schema", "dbos")
            dbos_logger.debug("Creating system database")
            self._notification_listener_polling_interval_sec = (
                self._config.get("runtimeConfig", {}).get(
                    "notification_listener_polling_interval_sec"
                )
                or 1.0
            )
            notification_coalesce_sec = (
                self._config.get("runtimeConfig", {}).get("notification_coalesce_sec")
                or DEFAULT_NOTIFICATION_COALESCE_SEC
            )
            system_database_url = self._config["system_database_url"]
            assert system_database_url is not None
            self._sys_db_field = SystemDatabase.create(
                system_database_url=system_database_url,
                engine_kwargs=self._config["database"]["sys_db_engine_kwargs"],
                engine=self._config["system_database_engine"],
                schema=schema,
                serializer=self._serializer,
                use_listen_notify=self._config["use_listen_notify"],
                executor_id=GlobalParams.executor_id,
                notification_listener_polling_interval_sec=self._notification_listener_polling_interval_sec,
                notification_coalesce_sec=notification_coalesce_sec,
                polling_concurrency=self._config["database"].get(
                    "sys_db_polling_concurrency"
                ),
                app_name=GlobalParams.app_name,
                observability_query_timeout_sec=self._config.get(
                    "runtimeConfig", {}
                ).get("observability_query_timeout_sec"),
                idle_transaction_timeout_sec=self._config["database"].get(
                    "sys_db_idle_transaction_timeout_sec"
                ),
                sharding=self._config.get("sharding", False),
            )
            if self._config.get("suspend_mode"):
                # Entitlement checked at construction, with the other config-enabled features.
                self._sys_db.suspend = _enterprise.load(
                    _enterprise.SUSPEND.description
                ).Suspend(self._sys_db)
            if self._workflow_archive is not None:
                # Before any workflow runs, so every terminal transition is queued for archiving.
                self._sys_db.archive_completions = True
                self._archiver = _enterprise.load(
                    _enterprise.WORKFLOW_ARCHIVE.description
                ).Archiver(self, self._workflow_archive)

            # Run migrations for the system database
            if self._config.get("run_migrations", True):
                dbos_logger.debug("Running system database migrations")
                self._sys_db.run_migrations()
            else:
                # Configured not to migrate, so verify instead: this process may not
                # be allowed to run DDL, but it still requires an up-to-date schema.
                dbos_logger.debug("Verifying system database migrations")
                self._sys_db.verify_migrations()

            # Built before recovery and queues start, as their workflows may use external objects.
            if self._external_stores:
                self._external_storage_field = _enterprise.load(
                    _enterprise.EXTERNAL_STORAGE.description
                ).ExternalStorage(
                    self._sys_db,
                    stores=self._external_stores,
                    serializer=self._serializer,
                    check_caller_owner=True,
                    is_active_workflow=self._active_workflows_set.is_active,
                )
                self._active_workflows_set.on_idle = (
                    self._external_storage_field.release_workflow
                )

            # Register the current application version
            self._sys_db.create_application_version(GlobalParams.app_version)
            latest = self._sys_db.get_latest_application_version()
            if latest["version_name"] != GlobalParams.app_version:
                dbos_logger.warning(
                    f"Current version '{GlobalParams.app_version}' is not the latest version. "
                    f"Latest version is '{latest['version_name']}'."
                )

            if self._registry.durable_object_map:
                _refuse_durable_objects_if_sharded(self)

            # Kafka consumers name their queue, so it is only resolvable now that every queue is registered; check here so a rejected consumer fails launch before any consumer or queue thread starts.
            if self._registry.kafka_registrations:
                from ._kafka import configure_kafka_queues, validate_kafka_consumers

                validate_kafka_consumers(self)
                configure_kafka_queues(self)

            # Recover local workflows if not using a recovery service
            if not self.conductor_key and not GlobalParams.dbos_cloud:
                dbos_logger.debug("Retrieving local pending workflows for recovery")
                workflow_ids = self._sys_db.get_pending_workflows(
                    GlobalParams.executor_id, GlobalParams.app_version
                )
                if (len(workflow_ids)) > 0:
                    self.logger.info(
                        f"Recovering {len(workflow_ids)} workflows from application version {GlobalParams.app_version}"
                    )
                else:
                    self.logger.info(
                        f"No workflows to recover from application version {GlobalParams.app_version}"
                    )
                self._executor.submit(startup_recovery_thread, self, workflow_ids)

            # Listen to notifications
            dbos_logger.debug("Starting notifications listener thread")
            notification_listener_thread = threading.Thread(
                target=self._sys_db.run_notification_listener,
                daemon=True,
            )
            notification_listener_thread.start()
            self._background_threads.append(notification_listener_thread)

            # Push coalesced NOTIFY payloads off the write path (no-op unless Postgres + L/N).
            dbos_logger.debug("Starting notifier thread")
            notifier_thread = threading.Thread(
                target=self._sys_db.run_notifier,
                daemon=True,
            )
            notifier_thread.start()
            self._background_threads.append(notifier_thread)

            # Create the internal queue if it has not yet been created
            self._registry.get_internal_queue()

            # Start the queue thread
            dbos_logger.debug("Starting queue thread")
            evt = threading.Event()
            self.background_thread_stop_events.append(evt)
            bg_queue_thread = threading.Thread(
                target=queue_thread, args=(evt, self), daemon=True
            )
            bg_queue_thread.start()
            self._background_threads.append(bg_queue_thread)

            # Start the background jobs thread
            jobs_thread = threading.Thread(
                target=background_jobs_thread,
                args=(self._background_jobs_stop_event, self),
                name=BACKGROUND_JOBS_THREAD_NAME,
                daemon=True,
            )
            jobs_thread.start()
            self._background_threads.append(jobs_thread)

            if self._archiver is not None:
                dbos_logger.debug("Starting workflow archiver")
                self._archiver.start()

            # Start the conductor thread if requested
            if GlobalParams.dbos_cloud:
                cloud_app_name = os.environ.get("DBOS__CONDUCTOR_APP_NAME")
                cloud_conductor_key = os.environ.get("DBOS__CONDUCTOR_KEY")
                cloud_conductor_url = os.environ.get("DBOS__CONDUCTOR_URL")
                if (
                    cloud_app_name is not None
                    and cloud_conductor_key is not None
                    and cloud_conductor_url is not None
                ):
                    dbos_logger.debug("Starting Conductor thread (DBOS Cloud)")
                    self.conductor_websocket = _enterprise.load().ConductorWebsocket(
                        self,
                        app_name=cloud_app_name,
                        conductor_url=cloud_conductor_url,
                        conductor_key=cloud_conductor_key,
                        executor_metadata=self._conductor_executor_metadata,
                        metadata_only_mode=self._conductor_metadata_only_mode,
                        alert_handler=self._alert_handler,
                    )
                    self.conductor_websocket.start()
            elif self.conductor_key is not None:
                conductor_url = self.conductor_url
                if conductor_url is None:
                    conductor_url = _enterprise.default_conductor_url()
                dbos_logger.debug("Starting Conductor thread")
                self.conductor_websocket = _enterprise.load().ConductorWebsocket(
                    self,
                    app_name=self._config["name"],
                    conductor_url=conductor_url,
                    conductor_key=self.conductor_key,
                    executor_metadata=self._conductor_executor_metadata,
                    metadata_only_mode=self._conductor_metadata_only_mode,
                    alert_handler=self._alert_handler,
                )
                self.conductor_websocket.start()

            # Grab any pollers that were deferred and start them
            dbos_logger.debug("Starting event receivers")
            for evt, func, args, kwargs in self._registry.pollers:
                self.background_thread_stop_events.append(evt)
                poller_thread = threading.Thread(
                    target=func, args=args, kwargs=kwargs, daemon=True
                )
                poller_thread.start()
                self._background_threads.append(poller_thread)
            self._registry.pollers = []

            # Start the auto-upgrade pass if any workflow takes part.
            auto_upgradable = bool(self._auto_upgradable_workflows())
            if auto_upgradable and self._sys_db.sharded:
                # Its queries aren't keyed by shard, so it doesn't run on a sharded database.
                dbos_logger.warning(
                    "Auto-upgrade is disabled: it is not supported on a sharded "
                    "system database."
                )
            elif auto_upgradable:
                # Workflows enroll one by one through DBOS.workflow(auto_upgrade=True),
                # which only launch can see; the config flag was checked at construction.
                if not self._auto_upgrade:
                    _enterprise.require_enterprise(
                        [_enterprise.AUTO_UPGRADE],
                        enterprise_key=self.transact_enterprise_key,
                        conductor_key=self.conductor_key,
                        conductor_url=self.conductor_url,
                    )
                auto_upgrade_interval_sec: float = (
                    self._config.get("runtimeConfig", {}).get(
                        "auto_upgrade_interval_sec"
                    )
                    or 30.0
                )
                auto_upgrade_grace_sec: float = (
                    self._config.get("runtimeConfig", {}).get("auto_upgrade_grace_sec")
                    or 0.0
                )
                self.auto_upgrader = AutoUpgradeThread(
                    self,
                    _enterprise.load(
                        _enterprise.AUTO_UPGRADE.description
                    ).AutoUpgradePass(self, grace_sec=auto_upgrade_grace_sec),
                    interval_sec=auto_upgrade_interval_sec,
                )
                self.auto_upgrader.start()

            # Start the dynamic scheduler thread
            scheduler_polling_interval_sec: float = (
                self._config.get("runtimeConfig", {}).get(
                    "scheduler_polling_interval_sec"
                )
                or 30.0
            )
            # Stopped with the background jobs, as a draining holder of their lock fires for everyone.
            scheduler_thread = threading.Thread(
                target=dynamic_scheduler_loop,
                args=(
                    self._background_jobs_stop_event,
                    self._sys_db,
                    scheduler_polling_interval_sec,
                    self._background_lease.held,
                ),
                daemon=True,
            )
            scheduler_thread.start()
            self._background_threads.append(scheduler_thread)

            dbos_logger.info("DBOS launched!")

            if self.conductor_key is None and not GlobalParams.dbos_cloud:
                # Hint the user to open the URL to register and set up Conductor
                app_name = self._config["name"]
                conductor_registration_url = (
                    f"https://console.dbos.dev/conductor/applications/{app_name}"
                )
                dbos_logger.info(
                    f"To view and manage workflows, connect to DBOS Conductor at: {conductor_registration_url}"
                )

            # Flush handlers and add OTLP to all loggers if enabled
            # to enable their export in DBOS Cloud
            if GlobalParams.dbos_cloud:
                for handler in dbos_logger.handlers:
                    handler.flush()
                add_otlp_to_all_loggers()
                add_transformer_to_all_loggers()
        except Exception as e:
            dbos_logger.error(f"DBOS failed to launch:", exc_info=e)
            raise

    @classmethod
    def reset_system_database(
        cls,
        *,
        system_database_url: Optional[str] = None,
        schema: Optional[str] = None,
        truncate: bool = False,
    ) -> None:
        """
        Destroy the DBOS system database. Useful for resetting the state of DBOS between tests.
        This is a destructive operation and should only be used in a test environment.
        More information on testing DBOS apps: https://docs.dbos.dev/python/tutorials/testing

        We recommend using `truncate=True` to empty the system database instead of destroying it;
        this is substantially faster.

        `schema` names the system schema to empty, defaulting to the configured one.
        """
        if _dbos_global_instance is not None:
            _dbos_global_instance._reset_system_database(
                system_database_url=system_database_url,
                schema=schema,
                truncate=truncate,
            )
        elif system_database_url is not None:
            SystemDatabase.reset_system_database(
                system_database_url, truncate=truncate, schema=schema
            )
        else:
            dbos_logger.warning(
                "reset_system_database has no effect because global DBOS object does not exist"
            )

    def _reset_system_database(
        self,
        *,
        system_database_url: Optional[str] = None,
        schema: Optional[str] = None,
        truncate: bool = False,
    ) -> None:
        assert (
            not self._launched
        ), "The system database cannot be reset after DBOS is launched. Resetting the system database is a destructive operation that should only be used in a test environment."
        if self._config.get("sharding"):
            raise DBOSException(_SHARDED_RESET_REFUSED)

        configured_url = self._config["system_database_url"]
        assert configured_url is not None
        SystemDatabase.reset_system_database(
            (
                system_database_url
                if system_database_url is not None
                else configured_url
            ),
            truncate=truncate,
            schema=(
                schema if schema is not None else self._config.get("dbos_system_schema")
            ),
        )

    def _destroy(self, *, workflow_completion_timeout_sec: int) -> None:
        self._initialized = False
        for event in self.background_thread_stop_events:
            event.set()
        # Queue workers wait on their wake events, so end those waits too; copied, as queue_thread may add one.
        for event in list(self._queue_wake_events.values()):
            event.set()
        if workflow_completion_timeout_sec > 0:
            deadline = time.time() + workflow_completion_timeout_sec
            while time.time() < deadline:
                time.sleep(1)
                active_workflows = len(self._active_workflows_set.activeList())
                if active_workflows > 0:
                    dbos_logger.info(
                        f"Attempting to shut down DBOS. {active_workflows} workflows remain active. IDs: {self._active_workflows_set.activeList()}"
                    )
                else:
                    break
        # The upgrader runs through the wait above: a draining executor can hold the lock that keeps every other from upgrading. Its pass closes while the system database is still connected.
        if self.auto_upgrader is not None:
            self.auto_upgrader.stop()
        self._background_jobs_stop_event.set()
        # Flushes what it has buffered while the system database is still connected.
        if self._archiver is not None:
            self._archiver.stop()
            self._archiver = None
        # Disconnect from Conductor only once the wait above is over, so the executor stays visibly alive to Conductor for its whole duration.
        if self.conductor_websocket is not None:
            self.conductor_websocket.stop()
        self._background_event_loop.stop()
        if self._executor_field is not None:
            self._executor_field.shutdown(wait=False, cancel_futures=True)
            self._executor_field = None
        if self._sys_db_field is not None:
            self._sys_db_field.stop_background_processes()
        for bg_thread in self._background_threads:
            bg_thread.join(timeout=10.0)
            if bg_thread.is_alive():
                dbos_logger.warning(
                    f"Background thread {bg_thread.name} did not exit within timeout"
                )
        if self._sys_db_field is not None:
            self._sys_db_field.destroy()
            self._sys_db_field = None
        # The registry keeps this instance until the next DBOS(), so stop it refusing pre-launch registrations.
        self._launched = False

    @classmethod
    def register_queue(
        cls,
        name: str,
        *,
        worker_concurrency: Optional[int] = None,
        global_concurrency: Optional[int] = None,
        partition_concurrency: Optional[int] = None,
        partition_worker_concurrency: Optional[int] = None,
        partition_limiter: Optional[QueueRateLimit] = None,
        limiter: Optional[QueueRateLimit] = None,
        polling_interval_sec: float = 1.0,
        on_conflict: QueueConflictResolution = "update_if_latest_version",
        # Deprecated, retained for backwards compatibility
        concurrency: Optional[int] = None,
    ) -> Queue:
        """
        Register a queue and persist its configuration to the system database.

        :param name: Unique name of the queue.
        :param worker_concurrency: Maximum number of workflows from this queue
            that may be running on a single executor at once. ``None`` means no
            per-executor limit. May be combined with ``concurrency``.
        :param global_concurrency: Maximum number of workflows from this queue that
            may be running globally (across all executors) at once. ``None`` (the
            default) means no global limit.
        :param partition_concurrency: Maximum number of workflows from any one
            partition of this queue that may be running globally (across all
            executors) at once.
        :param partition_worker_concurrency: Maximum number of workflows from any
            one partition of this queue that may be running on a single executor at
            once.
        :param partition_limiter: Rate limit applied to each partition separately,
            of the form ``{"limit": int, "period": float}``.

            Setting any ``partition_*`` limit makes the queue partitioned, so every
            enqueue must specify a ``queue_partition_key``, while
            ``global_concurrency``, ``worker_concurrency``, and ``limiter`` continue
            to apply to the queue as a whole. Deduplication IDs are unique across
            the whole queue, including all of its partitions.
        :param limiter: Rate limit configuration of the form
            ``{"limit": int, "period": float}``. At most ``limit`` workflows
            from the queue will start within any rolling window of ``period``
            seconds. ``None`` disables rate limiting.
        :param polling_interval_sec: How often (in seconds) the worker thread
            wakes up to look for runnable workflows on this queue.
        :param on_conflict: Behavior when a queue with the same name already
            exists in the database:

            - ``"update_if_latest_version"`` (default): overwrite the existing
              row only when the running application version is the latest
              registered version. Older versions in a rolling deploy will not
              overwrite the newer config.
            - ``"always_update"``: always overwrite the existing row.
            - ``"never_update"``: leave the existing row unchanged.

            A queue already registered by a different application raises in every
            mode: the name is its address, so a collision is not ours to resolve.

        :param concurrency: Deprecated. Use ``global_concurrency``.

        :returns: A :class:`Queue` reflecting the persisted configuration.
        """
        check_async("register_queue")
        Queue._validate_queue(
            name=name,
            concurrency=concurrency,
            worker_concurrency=worker_concurrency,
            global_concurrency=global_concurrency,
            partition_concurrency=partition_concurrency,
            partition_worker_concurrency=partition_worker_concurrency,
            partition_limiter=partition_limiter,
            polling_interval_sec=polling_interval_sec,
            limiter=limiter,
        )
        return cls._register_queue(
            snapshot_step_context(reserve_sleep_id=False),
            name,
            worker_concurrency=worker_concurrency,
            global_concurrency=global_concurrency,
            partition_concurrency=partition_concurrency,
            partition_worker_concurrency=partition_worker_concurrency,
            partition_limiter=partition_limiter,
            limiter=limiter,
            polling_interval_sec=polling_interval_sec,
            on_conflict=on_conflict,
            concurrency=concurrency,
        )

    @classmethod
    async def register_queue_async(
        cls,
        name: str,
        *,
        worker_concurrency: Optional[int] = None,
        global_concurrency: Optional[int] = None,
        partition_concurrency: Optional[int] = None,
        partition_worker_concurrency: Optional[int] = None,
        partition_limiter: Optional[QueueRateLimit] = None,
        limiter: Optional[QueueRateLimit] = None,
        polling_interval_sec: float = 1.0,
        on_conflict: QueueConflictResolution = "update_if_latest_version",
        # Deprecated, retained for backwards compatibility
        concurrency: Optional[int] = None,
    ) -> Queue:
        """Async version of :meth:`register_queue`."""
        Queue._validate_queue(
            name=name,
            concurrency=concurrency,
            worker_concurrency=worker_concurrency,
            global_concurrency=global_concurrency,
            partition_concurrency=partition_concurrency,
            partition_worker_concurrency=partition_worker_concurrency,
            partition_limiter=partition_limiter,
            polling_interval_sec=polling_interval_sec,
            limiter=limiter,
        )
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        return await asyncio.to_thread(
            lambda: cls._register_queue(
                step_ctx,
                name,
                worker_concurrency=worker_concurrency,
                global_concurrency=global_concurrency,
                partition_concurrency=partition_concurrency,
                partition_worker_concurrency=partition_worker_concurrency,
                partition_limiter=partition_limiter,
                limiter=limiter,
                polling_interval_sec=polling_interval_sec,
                on_conflict=on_conflict,
                concurrency=concurrency,
            )
        )

    @classmethod
    def _register_queue(
        cls,
        step_ctx: Optional[DBOSContext],
        name: str,
        *,
        worker_concurrency: Optional[int],
        global_concurrency: Optional[int],
        partition_concurrency: Optional[int],
        partition_worker_concurrency: Optional[int],
        partition_limiter: Optional[QueueRateLimit],
        limiter: Optional[QueueRateLimit],
        polling_interval_sec: float,
        on_conflict: QueueConflictResolution,
        concurrency: Optional[int],
    ) -> Queue:
        """Upsert a validated queue, as a step when called from a workflow."""
        dbos = _get_dbos_instance()

        def fn(c: Optional[sa.Connection]) -> Dict[str, Any]:
            if on_conflict == "always_update":
                update_existing = True
            elif on_conflict == "never_update":
                update_existing = False
            else:
                latest = dbos._sys_db.get_latest_application_version(conn=c)
                update_existing = latest["version_name"] == GlobalParams.app_version

            inserted = dbos._sys_db.upsert_queue(
                name=name,
                concurrency=(
                    concurrency if global_concurrency is None else global_concurrency
                ),
                worker_concurrency=worker_concurrency,
                rate_limit_max=limiter["limit"] if limiter else None,
                rate_limit_period_sec=limiter["period"] if limiter else None,
                partition_concurrency=partition_concurrency,
                partition_worker_concurrency=partition_worker_concurrency,
                partition_rate_limit_max=(
                    partition_limiter["limit"] if partition_limiter else None
                ),
                partition_rate_limit_period_sec=(
                    partition_limiter["period"] if partition_limiter else None
                ),
                polling_interval_sec=polling_interval_sec,
                update_existing=update_existing,
                conn=c,
            )
            queue = dbos._sys_db.get_queue(name, conn=c)
            assert queue is not None, f"Queue {name} missing from database after upsert"
            if inserted:
                listening = (
                    dbos._listening_queues is None or name in dbos._listening_queues
                )
                if listening:
                    dbos.logger.info("Registered and listening to new queue:")
                else:
                    dbos.logger.info("Registered new queue (not listening):")
                log_queue(queue)
            # Checkpoint plain data, which any serializer can store, and rebuild the Queue.
            return queue._to_checkpoint()

        return Queue._from_checkpoint(
            _write_as_step(step_ctx, "DBOS.registerQueue", fn)
        )

    @classmethod
    def retrieve_queue(cls, name: str) -> Optional[Queue]:
        """
        Retrieve a queue by name.

        Returns None if no queue with the given name has been registered in the
        system database.
        """
        check_async("retrieve_queue")
        return _get_dbos_instance()._sys_db.get_queue(name)

    @classmethod
    async def retrieve_queue_async(cls, name: str) -> Optional[Queue]:
        """Async version of :meth:`retrieve_queue`."""
        await cls._configure_asyncio_thread_pool()
        return await asyncio.to_thread(cls.retrieve_queue, name)

    @classmethod
    def delete_queue(cls, name: str) -> None:
        """Delete a queue. Pending workflows on it are unrecoverable."""
        check_async("delete_queue")
        cls._delete_queue(snapshot_step_context(reserve_sleep_id=False), name)

    @classmethod
    async def delete_queue_async(cls, name: str) -> None:
        """Async version of :meth:`delete_queue`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(cls._delete_queue, step_ctx, name)

    @classmethod
    def _delete_queue(cls, step_ctx: Optional[DBOSContext], name: str) -> None:
        sys_db = _get_dbos_instance()._sys_db
        _write_as_step(
            step_ctx, "DBOS.deleteQueue", lambda c: sys_db.delete_queue(name, conn=c)
        )

    def _queue_wake_event(self, name: str) -> threading.Event:
        # setdefault is atomic, so a waker and the queue's worker share one event.
        return self._queue_wake_events.setdefault(name, threading.Event())

    @classmethod
    def wake_queue(cls, name: str) -> None:
        """
        Trigger an immediate poll of this queue on this process, instead of waiting for its next polling interval.

        After waking up the queue thread, this call returns immediately.

        Only the queue thread of this process is woken.

        :param name: The name of the queue to poll.
        """
        dbos = _get_dbos_instance()
        if not dbos._launched:
            raise DBOSException("wake_queue called before DBOS is launched")
        if dbos._sys_db.sharded:
            raise DBOSException(
                "wake_queue is not supported on a sharded system database"
            )
        if dbos._listening_queues is not None and name not in dbos._listening_queues:
            raise DBOSException(f"This process does not listen to queue {name}")
        dbos._queue_wake_event(name).set()

    @classmethod
    def list_queues(
        cls, *, application_name: Optional[Union[str, List[str]]] = None
    ) -> List[Queue]:
        """
        List the queues registered in the system database.

        :param application_name: List only queues owned by these applications.
            By default, only list this application's queues.
        """
        check_async("list_queues")
        return cls._list_queues(
            snapshot_step_context(reserve_sleep_id=False), application_name
        )

    @classmethod
    async def list_queues_async(
        cls, *, application_name: Optional[Union[str, List[str]]] = None
    ) -> List[Queue]:
        """Async version of :meth:`list_queues`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        return await asyncio.to_thread(cls._list_queues, step_ctx, application_name)

    @classmethod
    def _list_queues(
        cls,
        step_ctx: Optional[DBOSContext],
        application_name: Optional[Union[str, List[str]]],
    ) -> List[Queue]:
        sys_db = _get_dbos_instance()._sys_db

        def fn() -> List[Dict[str, Any]]:
            return [
                q._to_checkpoint()
                for q in sys_db.list_queues(application_name=application_name)
            ]

        data = sys_db.call_function_as_step(
            _retried_as_step(sys_db, step_ctx, fn), "DBOS.listQueues", step_ctx
        )
        return [Queue._from_checkpoint(d) for d in data]

    # Decorators for DBOS functionality
    @classmethod
    def workflow(
        cls,
        *,
        name: Optional[str] = None,
        max_recovery_attempts: Optional[int] = DEFAULT_MAX_RECOVERY_ATTEMPTS,
        serialization_type: Optional[WorkflowSerializationFormat] = None,
        validate_args: Optional["ValidateArgsCallable"] = None,
        auto_upgrade: Optional[bool] = None,
    ) -> Callable[[Callable[P, R]], Callable[P, R]]:
        """Decorate a function for use as a DBOS workflow."""
        return decorate_workflow(
            _get_or_create_dbos_registry(),
            name,
            max_recovery_attempts,
            serialization_type=serialization_type,
            validate_args=validate_args,
            auto_upgrade=auto_upgrade,
        )

    @classmethod
    def step(
        cls,
        *,
        name: Optional[str] = None,
        retries_allowed: bool = False,
        interval_seconds: float = 1.0,
        max_attempts: int = 3,
        backoff_rate: float = 2.0,
        max_interval_seconds: float = DEFAULT_MAX_RETRY_INTERVAL_SECONDS,
        should_retry: Optional[
            Callable[[BaseException], Union[bool, Awaitable[bool]]]
        ] = None,
        preemptible: bool = False,
        timeout_seconds: Optional[float] = None,
        durable_retries: bool = False,
    ) -> Callable[[Callable[P, R]], Callable[P, R]]:
        """
        Decorate and configure a function for use as a DBOS step.

        Args:
            retries_allowed(bool): If true, enable retries on thrown exceptions
            interval_seconds(float): Time between retry attempts
            backoff_rate(float): Multiplier for exponentially increasing `interval_seconds` between retries
            max_attempts(int): Maximum number of retries before raising an exception
            max_interval_seconds(float): Upper bound on the delay between retry attempts (default: one hour)
            should_retry(Callable[[BaseException], Union[bool, Awaitable[bool]]]):
                Optional predicate called with a raised exception to decide whether the
                step should be retried. If it returns False (or an awaitable resolving
                to False), the exception is re-raised immediately without further
                retries. Async validators are only supported for async steps.
            preemptible(bool): If True, cancel the (async) step if its workflow is cancelled.
                Only supported for async steps.
            timeout_seconds(Optional[float]): If set, cancel the (async) step and raise
                DBOSStepTimeoutError if it runs for longer than this many seconds. Only
                supported for async steps. Each retry attempt gets a fresh timeout. The
                timeout is inert outside a workflow, where the step runs as a normal
                function call.
            durable_retries(bool): If True, retry durably: checkpoint each attempt and
                each backoff sleep as its own step, so a recovered workflow resumes from its
                last attempt.

        """

        return decorate_step(
            _get_or_create_dbos_registry(),
            name=name,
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

    @classmethod
    def dbos_class(
        cls, class_name: Optional[str] = None
    ) -> Callable[[Type[T]], Type[T]]:
        """
        Decorate a class that contains DBOS member functions.

        All DBOS classes must be decorated, as this associates the class with
        its member functions. Class names must be globally unique. By default, the class name is class.__qualname__  but you can optionally provide a class name that is different from the default name.
        """

        def register_class(cls: Type[T]) -> Type[T]:
            if _durable_object_info(cls) is not None:
                raise DBOSException(
                    f"Durable object {cls.__qualname__} cannot also be decorated with @DBOS.dbos_class"
                )
            # Register the class with the DBOS registry
            _get_or_create_dbos_registry().create_class_info(cls, class_name)
            setattr(cls, DBOS_CLASS_MARKER_ATTR, True)
            return cls

        return register_class

    @classmethod
    def durable_object(
        cls,
        name: str,
        *,
        serialization_type: Optional[WorkflowSerializationFormat] = None,
    ) -> Callable[[Type[T]], Type[T]]:
        """Register a DurableObject subclass as the durable object ``name``, whose instances
        come from ``ref(object_id)``."""

        def register(target: Type[T]) -> Type[T]:
            return _get_or_create_dbos_registry().register_durable_object(
                target, name, serialization_type
            )

        return register

    @classmethod
    def default_required_roles(cls, roles: List[str]) -> Callable[[Type[T]], Type[T]]:
        """
        Decorate a class with the default list of required roles.

        The defaults can be overridden on a per-function basis with `required_roles`.

        Args:
            roles(List[str]): The list of roles to be used on class member functions

        """

        return default_required_roles(_get_or_create_dbos_registry(), roles)

    @classmethod
    def required_roles(cls, roles: List[str]) -> Callable[[F], F]:
        """
        Decorate a function with a list of required access roles.

        If the function is called from a context that does not provide at least one
        role from the list, a `DBOSNotAuthorizedError` exception will be raised.

        Args:
            roles(List[str]): The list of roles to be used on class member functions

        """

        return required_roles(roles)

    @classmethod
    def kafka_consumer(
        cls,
        config: dict[str, Any],
        topics: list[str],
        *,
        ordering: Optional[KafkaOrdering] = None,
        batch_size: int = 250,
        queue_name: Optional[str] = None,
    ) -> Callable[[_KafkaConsumerWorkflow], _KafkaConsumerWorkflow]:
        """Decorate a function to be used as a Kafka consumer.

        Args:
            config: confluent-kafka consumer configuration.
            topics: Topics (or ^-prefixed regexes) to subscribe to.
            ordering: "none" (default) processes messages in parallel;
                "partition" processes them serially per topic partition
                (Kafka's delivery-order guarantee) and in parallel across
                partitions; "topic" processes them serially per topic.
            batch_size: Maximum number of messages consumed and durably
                enqueued per batch.
            queue_name: Name of an optional queue on which consumer workflows
                run. It must not be a partitioned queue, and is only valid
                with ordering="none"; ordered consumers share an internal
                partitioned queue.

        All consumers without a custom queue share process-global internal
        queues, so those queues' polling interval is set once for the process
        with the kafka_queue_polling_interval_sec DBOSConfig field, not here.
        """
        try:
            from ._kafka import kafka_consumer

            return kafka_consumer(
                _get_or_create_dbos_registry(),
                config,
                topics,
                ordering=ordering,
                batch_size=batch_size,
                queue_name=queue_name,
            )
        except ModuleNotFoundError as e:
            raise DBOSException(
                f"{e.name} dependency not found. Please install {e.name} via your package manager."
            ) from e

    @classmethod
    def start_workflow(
        cls,
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> WorkflowHandle[R]:
        """Invoke a workflow function in the background, returning a handle to the ongoing execution."""
        # check_async("start_workflow") # This should be avoided, because it blocks event loop briefly
        return start_workflow(_get_dbos_instance(), func, args, kwargs)

    @classmethod
    async def start_workflow_async(
        cls,
        func: Callable[P, Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> WorkflowHandleAsync[R]:
        """Invoke a workflow function on the event loop, returning a handle to the ongoing execution."""
        _validate_enqueue_only_options(get_workflow_start_options(), None)
        child_ctx = DBOSContext.create_start_workflow_child(get_local_dbos_context())
        await cls._configure_asyncio_thread_pool()
        return await start_workflow_async(
            _get_dbos_instance(), child_ctx, func, args, kwargs
        )

    @classmethod
    def enqueue_workflow(
        cls,
        queue_name: str,
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> WorkflowHandle[R]:
        """Enqueue a workflow on a queue, returning a handle to the ongoing execution."""
        queue = Queue(
            queue_name, database_backed_queue=True, token=_INTERNAL_QUEUE_CONSTRUCTION
        )
        return queue.enqueue(func, *args, **kwargs)

    @classmethod
    async def enqueue_workflow_async(
        cls,
        queue_name: str,
        func: Callable[P, Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> WorkflowHandleAsync[R]:
        """Async version of :meth:`enqueue_workflow`."""
        await cls._configure_asyncio_thread_pool()
        queue = Queue(
            queue_name, database_backed_queue=True, token=_INTERNAL_QUEUE_CONSTRUCTION
        )
        return await queue.enqueue_async(func, *args, **kwargs)

    @classmethod
    def enqueue_workflow_with_options(
        cls, options: EnqueueOptions, *args: Any, **kwargs: Any
    ) -> WorkflowHandle[Any]:
        """Enqueue a workflow by options, without a reference to its function.

        Takes the same options as :meth:`DBOSClient.enqueue` and builds the same
        row, so the workflow may be implemented by another process, as long as
        it shares this system database. Can safely be called from inside a
        workflow, the enqueued workflow is recorded as a child.

        Unlike :meth:`enqueue_workflow`, options are deliberately not validated
        against the local registry, and ``app_version`` is left unset unless
        given. An unset ``app_version`` is only dequeued by an executor running
        the latest registered application version.

        The enqueued workflow is owned by this application unless
        ``application_name`` names another one.
        """
        return enqueue_workflow_with_options(
            _get_dbos_instance(), options, args, kwargs
        )

    @classmethod
    async def enqueue_workflow_with_options_async(
        cls, options: EnqueueOptions, *args: Any, **kwargs: Any
    ) -> WorkflowHandleAsync[Any]:
        """Async version of :meth:`enqueue_workflow_with_options`."""
        # All context management runs before the first await, for concurrency safety.
        child_ctx = DBOSContext.create_start_workflow_child(get_local_dbos_context())
        await cls._configure_asyncio_thread_pool()
        return await enqueue_workflow_with_options_async(
            _get_dbos_instance(), child_ctx, options, args, kwargs
        )

    @classmethod
    @overload
    def run_step(
        cls,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    @classmethod
    @overload
    def run_step(
        cls,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    @classmethod
    def run_step(
        cls,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, Coroutine[Any, Any, R]] | Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R:
        """Invoke a step function and checkpoint its result."""
        check_async("run_step")

        return run_step(
            _get_dbos_instance(),
            snapshot_step_context(reserve_ids=_reserved_step_ids(dbos_step_options)),
            func,
            dbos_step_options or {},
            args,
            kwargs,
        )

    @classmethod
    @overload
    async def run_step_async(
        cls,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    @classmethod
    @overload
    async def run_step_async(
        cls,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    @classmethod
    async def run_step_async(
        cls,
        dbos_step_options: Optional[StepOptions],
        func: Callable[P, Coroutine[Any, Any, R]] | Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R:
        """Invoke a step function on the event loop and checkpoint its result."""
        try:
            asyncio.get_running_loop()
        except:
            raise RuntimeError(
                "run_step_async() was called while an event loop is not running. "
                "Use run_step(...) instead."
            )
        else:
            pass

        step_ctx = snapshot_step_context(
            reserve_ids=_reserved_step_ids(dbos_step_options)
        )
        await cls._configure_asyncio_thread_pool()
        return await run_step_async(
            _get_dbos_instance(),
            step_ctx,
            func,
            dbos_step_options or {},
            args,
            kwargs,
        )

    @classmethod
    def reserve_step(cls) -> StepReservation:
        """Draw the next step ID now, so a step can run at it later (for example, from another task).
        Must be called from workflow code, not from a step or transaction; run the reservation with `run` or `run_async`.
        """
        ctx = get_local_dbos_context()
        if ctx is None or not ctx.is_workflow():
            raise DBOSException(
                "DBOS.reserve_step must be called from a workflow, outside any step or transaction"
            )
        return StepReservation(ctx.snapshot_step_ctx())

    @classmethod
    def get_workflow_status(
        cls, workflow_id: str, *, shard_key: Optional[str] = None
    ) -> Optional[WorkflowStatus]:
        """Return the status of a workflow execution."""
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("get_workflow_status")

            def fn() -> Optional[WorkflowStatus]:
                return get_workflow(_get_dbos_instance()._sys_db, workflow_id)

            return _get_dbos_instance()._sys_db.call_function_as_step(
                fn, "DBOS.getStatus", snapshot_step_context(reserve_sleep_id=False)
            )

    @classmethod
    async def get_workflow_status_async(
        cls, workflow_id: str, *, shard_key: Optional[str] = None
    ) -> Optional[WorkflowStatus]:
        """Return the status of a workflow execution."""
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            await cls._configure_asyncio_thread_pool()

            def fn() -> Optional[WorkflowStatus]:
                return get_workflow(_get_dbos_instance()._sys_db, workflow_id)

            return await asyncio.to_thread(
                _get_dbos_instance()._sys_db.call_function_as_step,
                fn,
                "DBOS.getStatus",
                step_ctx,
            )

    @classmethod
    def get_result(
        cls,
        workflow_id: str,
        *,
        shard_key: Optional[str] = None,
        suspend: bool = False,
    ) -> Optional[Any]:
        """Await and return the result of a workflow execution.

        With `suspend=True` (Transact Enterprise), a wait parks the calling workflow in the database
        instead of holding a thread; the awaited workflow's completion re-enqueues it.
        """
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("get_result")
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            dbos = _get_dbos_instance()
            hooks = result_suspend_hooks(dbos, step_ctx) if suspend else None

            def fn() -> Optional[Any]:
                if hooks is not None:
                    hooks[0].result_suspend(hooks[1], [workflow_id])
                return dbos._sys_db.await_workflow_result(
                    workflow_id, DEFAULT_POLLING_INTERVAL
                )

            return dbos._sys_db.call_function_as_step(fn, "DBOS.getResult", step_ctx)

    @classmethod
    async def get_result_async(
        cls,
        workflow_id: str,
        *,
        shard_key: Optional[str] = None,
        suspend: bool = False,
    ) -> Optional[Any]:
        """Await and return the result of a workflow execution."""
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            await cls._configure_asyncio_thread_pool()
            dbos = _get_dbos_instance()
            hooks = result_suspend_hooks(dbos, step_ctx) if suspend else None

            async def fn() -> Optional[Any]:
                if hooks is not None:
                    # to_thread copies the context, so the hook sees this execution's owner token.
                    await asyncio.to_thread(
                        hooks[0].result_suspend, hooks[1], [workflow_id]
                    )
                return await dbos._sys_db.await_workflow_result_async(
                    workflow_id, DEFAULT_POLLING_INTERVAL
                )

            return await dbos._sys_db.call_coroutine_as_step(
                fn, "DBOS.getResult", step_ctx
            )

    @classmethod
    def wait_all(
        cls,
        handles: List[WorkflowHandle[R]],
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
    ) -> List[WorkflowHandle[R]]:
        """Wait for every workflow to reach a terminal status, without fetching results.

        Return the handles in input order, including duplicates. Failed and
        cancelled children count as finished. Call get_result() on individual
        handles to read values or raise their errors. An ID with no status row
        remains pending. Inside a workflow this records one durable step.
        """
        check_async("wait_all")
        if not handles:
            return []
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        db = _get_dbos_instance()._sys_db
        keys = _wait_all_keys(handles)
        caller = step_ctx.workflow_id if step_ctx and step_ctx.is_workflow() else None

        def wait() -> None:
            db.await_all_workflow_ids(list(keys), polling_interval_sec, caller)

        with bind_shard_keys(keys):
            db.call_function_as_step(wait, "DBOS.waitAll", step_ctx)
        return handles

    @classmethod
    async def wait_all_async(
        cls,
        handles: List[WorkflowHandleAsync[R]],
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
    ) -> List[WorkflowHandleAsync[R]]:
        """Async version of :meth:`wait_all`. Concurrent waits share status polling."""
        if not handles:
            return []
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        db = _get_dbos_instance()._sys_db
        keys = _wait_all_keys(handles)
        caller = step_ctx.workflow_id if step_ctx and step_ctx.is_workflow() else None

        async def wait() -> None:
            await db.await_all_workflow_ids_async(
                list(keys), polling_interval_sec, caller
            )

        with bind_shard_keys(keys):
            await db.call_coroutine_as_step(wait, "DBOS.waitAll", step_ctx)
        return handles

    @classmethod
    def wait_first(
        cls,
        handles: List[WorkflowHandle[Any]],
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> WorkflowHandle[Any]:
        """Wait for any one of the given workflow handles to complete and return it.

        Polls the database until at least one workflow's status is no longer
        PENDING, ENQUEUED, DELAYED, or SUSPENDED, then returns the corresponding handle.

        With `suspend=True` (Transact Enterprise), a wait parks the calling workflow in the database
        instead of holding a thread; the first awaited workflow's completion re-enqueues it.
        """
        check_async("wait_first")
        if not handles:
            raise ValueError("handles must not be empty")
        workflow_ids = [h.workflow_id for h in handles]
        if len(set(workflow_ids)) != len(workflow_ids):
            raise ValueError("handles must not contain duplicate workflow IDs")
        handle_map: Dict[str, WorkflowHandle[Any]] = {h.workflow_id: h for h in handles}
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        dbos = _get_dbos_instance()
        hooks = result_suspend_hooks(dbos, step_ctx, "wait_first") if suspend else None

        def fn() -> str:
            if hooks is not None:
                hooks[0].result_suspend(hooks[1], workflow_ids)
            return dbos._sys_db.await_first_workflow_id(
                workflow_ids, polling_interval_sec
            )

        with bind_shard_keys({h.workflow_id: h.shard_key for h in handles}):
            completed_id: str = dbos._sys_db.call_function_as_step(
                fn, "DBOS.waitFirst", step_ctx
            )
        return handle_map[completed_id]

    @classmethod
    async def wait_first_async(
        cls,
        handles: List[WorkflowHandleAsync[Any]],
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> WorkflowHandleAsync[Any]:
        """Async version of :meth:`wait_first`.

        Wait for any one of the given workflow handles to complete and return it.
        """
        if not handles:
            raise ValueError("handles must not be empty")
        workflow_ids = [h.workflow_id for h in handles]
        if len(set(workflow_ids)) != len(workflow_ids):
            raise ValueError("handles must not contain duplicate workflow IDs")
        handle_map: Dict[str, WorkflowHandleAsync[Any]] = {
            h.workflow_id: h for h in handles
        }

        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        dbos = _get_dbos_instance()
        hooks = result_suspend_hooks(dbos, step_ctx, "wait_first") if suspend else None

        async def fn() -> str:
            if hooks is not None:
                # to_thread copies the context, so the hook sees this execution's owner token.
                await asyncio.to_thread(hooks[0].result_suspend, hooks[1], workflow_ids)
            return await dbos._sys_db.await_first_workflow_id_async(
                workflow_ids, polling_interval_sec
            )

        with bind_shard_keys({h.workflow_id: h.shard_key for h in handles}):
            completed_id: str = await dbos._sys_db.call_coroutine_as_step(
                fn, "DBOS.waitFirst", step_ctx
            )
        return handle_map[completed_id]

    @classmethod
    def retrieve_workflow(
        cls,
        workflow_id: str,
        existing_workflow: bool = True,
        *,
        shard_key: Optional[str] = None,
    ) -> WorkflowHandle[R]:
        """Return a `WorkflowHandle` for a workflow execution."""
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("retrieve_workflow")
            dbos = _get_dbos_instance()
            if existing_workflow:
                stat = dbos.get_workflow_status(workflow_id)
                if stat is None:
                    raise DBOSNonExistentWorkflowError("target", workflow_id)
            # The resolved key, so the handle also works outside this binding.
            return WorkflowHandlePolling(
                workflow_id, dbos, shard_key=dbos._sys_db._key_hint(workflow_id)
            )

    @classmethod
    async def retrieve_workflow_async(
        cls,
        workflow_id: str,
        existing_workflow: bool = True,
        *,
        shard_key: Optional[str] = None,
    ) -> WorkflowHandleAsync[R]:
        """Return a `WorkflowHandle` for a workflow execution."""
        with bind_shard_keys({workflow_id: shard_key}):
            dbos = _get_dbos_instance()
            if existing_workflow:
                step_ctx = snapshot_step_context(reserve_sleep_id=False)
                await cls._configure_asyncio_thread_pool()

                def fn() -> Optional[WorkflowStatus]:
                    return get_workflow(_get_dbos_instance()._sys_db, workflow_id)

                stat = await asyncio.to_thread(
                    _get_dbos_instance()._sys_db.call_function_as_step,
                    fn,
                    "DBOS.getStatus",
                    step_ctx,
                )
                if stat is None:
                    raise DBOSNonExistentWorkflowError("target", workflow_id)
            # The resolved key, so the handle also works outside this binding.
            return WorkflowHandleAsyncPolling(
                workflow_id, dbos, shard_key=dbos._sys_db._key_hint(workflow_id)
            )

    @classmethod
    def send(
        cls,
        destination_id: str,
        message: Any,
        topic: Optional[str] = None,
        *,
        idempotency_key: Optional[str] = None,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        send_to_forks: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Send a message to a workflow execution.

        If `send_to_forks` is set, the message is also delivered to all workflows
        recursively forked from `destination_id`.
        """
        check_async("send")
        return send_bulk(
            _get_dbos_instance(),
            snapshot_step_context(),
            [SendMessage(destination_id, message, topic, idempotency_key, shard_key)],
            serialization_type=serialization_type,
            function_name="DBOS.send",
            span_name="send",
            send_to_forks=send_to_forks,
        )

    @classmethod
    async def send_async(
        cls,
        destination_id: str,
        message: Any,
        topic: Optional[str] = None,
        *,
        idempotency_key: Optional[str] = None,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        send_to_forks: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Send a message to a workflow execution.

        If `send_to_forks` is set, the message is also delivered to all workflows
        recursively forked from `destination_id`.
        """
        ctx = snapshot_step_context()
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(
            send_bulk,
            _get_dbos_instance(),
            ctx,
            [SendMessage(destination_id, message, topic, idempotency_key, shard_key)],
            serialization_type=serialization_type,
            function_name="DBOS.send",
            span_name="send",
            send_to_forks=send_to_forks,
        )

    @classmethod
    def send_bulk(
        cls,
        messages: List[SendMessage],
        *,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        send_to_forks: bool = False,
    ) -> None:
        """Send many messages to workflow executions in a single transaction.

        If `send_to_forks` is set, every message is also delivered to all
        workflows recursively forked from its destination.
        """
        check_async("send_bulk")
        return send_bulk(
            _get_dbos_instance(),
            snapshot_step_context(),
            messages,
            serialization_type=serialization_type,
            function_name="DBOS.send_bulk",
            span_name="send_bulk",
            send_to_forks=send_to_forks,
        )

    @classmethod
    async def send_bulk_async(
        cls,
        messages: List[SendMessage],
        *,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        send_to_forks: bool = False,
    ) -> None:
        """Send many messages to workflow executions in a single transaction.

        If `send_to_forks` is set, every message is also delivered to all
        workflows recursively forked from its destination.
        """
        ctx = snapshot_step_context()
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(
            send_bulk,
            _get_dbos_instance(),
            ctx,
            messages,
            serialization_type=serialization_type,
            function_name="DBOS.send_bulk",
            span_name="send_bulk",
            send_to_forks=send_to_forks,
        )

    @classmethod
    def recv(
        cls,
        topic: Optional[str] = None,
        timeout_seconds: float = 60,
        *,
        suspend: bool = False,
    ) -> Any:
        """
        Receive a workflow message.

        This function must be called from within a workflow.
        `recv` will return the message sent on `topic`, waiting if necessary.

        With `suspend=True` (Transact Enterprise), a recv that has to wait parks the workflow in the database
        and exits its execution instead of holding a thread; a `send` on the topic or the
        timeout re-enqueues it and the replayed recv returns the message.
        """
        check_async("recv")
        cur_ctx = snapshot_step_context(reserve_sleep_id=True)
        if cur_ctx is None or not cur_ctx.is_workflow():
            raise DBOSException("recv() must be called from within a workflow")
        attributes: TracedAttributes = {"name": "recv"}
        with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
            timeout_function_id = ctx.curr_step_function_id + 1
            if suspend:
                return suspend_hooks(_get_dbos_instance(), "recv").recv_suspend(
                    ctx.workflow_id,
                    ctx.curr_step_function_id,
                    timeout_function_id,
                    topic,
                    timeout_seconds,
                )
            return _get_dbos_instance()._sys_db.recv(
                ctx.workflow_id,
                ctx.curr_step_function_id,
                timeout_function_id,
                topic,
                timeout_seconds,
            )

    @classmethod
    async def recv_async(
        cls,
        topic: Optional[str] = None,
        timeout_seconds: float = 60,
        *,
        suspend: bool = False,
    ) -> Any:
        """
        Receive a workflow message.

        This function must be called from within a workflow.
        `recv_async` will return the message sent on `topic`, asynchronously waiting if necessary.
        """
        cur_ctx = snapshot_step_context(reserve_sleep_id=True)
        if cur_ctx is None or not cur_ctx.is_workflow():
            raise DBOSException("recv() must be called from within a workflow")
        await cls._configure_asyncio_thread_pool()
        attributes: TracedAttributes = {"name": "recv"}
        with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
            timeout_function_id = ctx.curr_step_function_id + 1
            if suspend:
                # to_thread copies the context, so the hook sees this execution's owner token.
                return await asyncio.to_thread(
                    suspend_hooks(_get_dbos_instance(), "recv").recv_suspend,
                    ctx.workflow_id,
                    ctx.curr_step_function_id,
                    timeout_function_id,
                    topic,
                    timeout_seconds,
                )
            return await _get_dbos_instance()._sys_db.recv_async(
                ctx.workflow_id,
                ctx.curr_step_function_id,
                timeout_function_id,
                topic,
                timeout_seconds,
            )

    @classmethod
    def sleep(cls, seconds: float, *, suspend: bool = False) -> None:
        """
        Sleep for the specified time (in seconds).

        It is important to use `DBOS.sleep` or `DBOS.sleep_async` (as opposed to any other sleep) within workflows,
        as the DBOS sleep methods are durable and completed sleeps will be skipped during recovery.

        With `suspend=True` (Transact Enterprise), the sleep parks the workflow in the database and
        exits its execution instead of holding a thread; once the duration has passed the workflow
        is re-enqueued and the replayed sleep returns at once.
        """
        check_async("sleep")
        if seconds <= 0:
            return
        cur_ctx = snapshot_step_context()
        record = record_sleep_suspend if suspend else record_sleep
        duration = record(_get_dbos_instance(), cur_ctx, seconds)
        time.sleep(duration)

    @classmethod
    async def sleep_async(cls, seconds: float, *, suspend: bool = False) -> None:
        """
        Sleep for the specified time (in seconds).

        It is important to use `DBOS.sleep` or `DBOS.sleep_async` (as opposed to any other sleep) within workflows,
        as the DBOS sleep methods are durable and completed sleeps will be skipped during recovery.
        """
        if seconds <= 0:
            return
        cur_ctx = snapshot_step_context()
        await cls._configure_asyncio_thread_pool()
        record = record_sleep_suspend if suspend else record_sleep
        duration = await asyncio.to_thread(
            record, _get_dbos_instance(), cur_ctx, seconds
        )
        await asyncio.sleep(duration)

    @classmethod
    async def asyncio_wait(
        cls,
        fs: List[Awaitable[Any]],
        *,
        timeout: Optional[float] = None,
        return_when: str = asyncio.ALL_COMPLETED,
    ) -> tuple[set[asyncio.Task[Any]], set[asyncio.Task[Any]]]:
        """
        Durable version of asyncio.wait.

        Checkpoints which tasks are done vs pending so the result is
        deterministic during workflow recovery.

        When called outside a workflow, falls back to regular `asyncio.wait`.
        """
        cur_ctx = snapshot_step_context()
        fs_list = [asyncio.ensure_future(f) for f in fs]
        if cur_ctx is None or not cur_ctx.is_workflow():
            result: tuple[set[Any], set[Any]] = await asyncio.wait(
                fs_list, timeout=timeout, return_when=return_when
            )
            return result

        await cls._configure_asyncio_thread_pool()
        dbos = _get_dbos_instance()
        attributes: TracedAttributes = {"name": "asyncio_wait"}

        with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
            start_time = int(time.time() * 1000)
            recorded = await asyncio.to_thread(
                dbos._sys_db.check_operation_execution,
                ctx.workflow_id,
                ctx.curr_step_function_id,
                "DBOS.asyncio_wait",
            )

            if recorded is not None:
                recorded_indices: set[int] = set(
                    deserialize_value(
                        recorded["output"],
                        recorded["serialization"],
                        dbos._serializer,
                    )
                    or []
                )
                done = {fs_list[i] for i in recorded_indices}
                pending = {
                    fs_list[i] for i in range(len(fs_list)) if i not in recorded_indices
                }
                if done:
                    await asyncio.wait(done)
                return done, pending
            else:
                done, pending = await asyncio.wait(
                    fs_list, timeout=timeout, return_when=return_when
                )
                done_idx_list = [i for i, f in enumerate(fs_list) if f in done]
                serialized_output, serialization = serialize_value(
                    done_idx_list, None, dbos._serializer
                )
                await asyncio.to_thread(
                    dbos._sys_db.record_operation_result,
                    {
                        "workflow_uuid": ctx.workflow_id,
                        "function_id": ctx.curr_step_function_id,
                        "function_name": "DBOS.asyncio_wait",
                        "output": serialized_output,
                        "error": None,
                        "serialization": serialization,
                        "started_at_epoch_ms": start_time,
                        "child_workflow_id": None,
                    },
                )
                return done, pending

    @classmethod
    def store_external_object(
        cls,
        value: T,
        *,
        owner_workflow_id: Optional[str] = None,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        key: Optional[str] = None,
        shard_key: Optional[str] = None,
        store_id: Optional[str] = None,
        cache: bool = True,
    ) -> ExternalObjectRef[T]:
        """Upload a value to an external store (if there are multiple, specify one with store_id) and return a ref to it. A bytes value is stored as is, without serialization, which is fastest for large objects.
        Within a workflow, cache keeps the stored bytes in memory until the workflow finishes, so later loads in this process skip the download; pass cache=False for values too large to hold.
        """
        check_async("store_external_object")
        external_storage = _get_dbos_instance()._external_storage()
        ctx = get_local_dbos_context()
        owner = _external_object_owner(ctx, owner_workflow_id, shard_key)
        serialization_type = _external_object_serialization(ctx, serialization_type)
        with bind_shard_keys({owner: shard_key}):
            if ctx is not None and ctx.is_workflow():
                return cls.run_step(
                    {"name": "DBOS.storeExternalObject"},
                    external_storage.store,
                    value,
                    owner_workflow_id=owner,
                    serialization_type=serialization_type,
                    key=key,
                    store_id=store_id,
                    cache=cache,
                )
            return external_storage.store(
                value,
                owner_workflow_id=owner,
                serialization_type=serialization_type,
                key=key,
                store_id=store_id,
                cache=cache,
            )

    @classmethod
    async def store_external_object_async(
        cls,
        value: T,
        *,
        owner_workflow_id: Optional[str] = None,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        key: Optional[str] = None,
        shard_key: Optional[str] = None,
        store_id: Optional[str] = None,
        cache: bool = True,
    ) -> ExternalObjectRef[T]:
        """Upload a value to an external store (if there are multiple, specify one with store_id) and return a ref to it. A bytes value is stored as is, without serialization, which is fastest for large objects.
        Within a workflow, cache keeps the stored bytes in memory until the workflow finishes, so later loads in this process skip the download; pass cache=False for values too large to hold.
        """
        external_storage = _get_dbos_instance()._external_storage()
        await cls._configure_asyncio_thread_pool()
        ctx = get_local_dbos_context()
        owner = _external_object_owner(ctx, owner_workflow_id, shard_key)
        serialization_type = _external_object_serialization(ctx, serialization_type)
        with bind_shard_keys({owner: shard_key}):
            if ctx is not None and ctx.is_workflow():
                return await cls.run_step_async(
                    {"name": "DBOS.storeExternalObject"},
                    external_storage.store_async,
                    value,
                    owner_workflow_id=owner,
                    serialization_type=serialization_type,
                    key=key,
                    store_id=store_id,
                    cache=cache,
                )
            return await external_storage.store_async(
                value,
                owner_workflow_id=owner,
                serialization_type=serialization_type,
                key=key,
                store_id=store_id,
                cache=cache,
            )

    @classmethod
    def load_external_object(
        cls, ref: ExternalObjectRef[T], *, cache: bool = True
    ) -> T:
        """Load the value an external object ref points to. Call it from a step, not a workflow, and use the value in that step: a step's return value is checkpointed, so return only a small result.
        A value cached in this process is read from memory; otherwise, within a workflow, cache keeps the downloaded bytes in memory until the workflow finishes.
        """
        check_async("load_external_object")
        _refuse_load_in_workflow("load_external_object")
        return cast(T, _get_dbos_instance()._external_storage().get(ref, cache=cache))

    @classmethod
    async def load_external_object_async(
        cls, ref: ExternalObjectRef[T], *, cache: bool = True
    ) -> T:
        """Load the value an external object ref points to. Call it from a step, not a workflow, and use the value in that step: a step's return value is checkpointed, so return only a small result.
        A value cached in this process is read from memory; otherwise, within a workflow, cache keeps the downloaded bytes in memory until the workflow finishes.
        """
        _refuse_load_in_workflow("load_external_object_async")
        external_storage = _get_dbos_instance()._external_storage()
        await cls._configure_asyncio_thread_pool()
        return cast(T, await external_storage.get_async(ref, cache=cache))

    @classmethod
    def set_event(
        cls,
        key: str,
        value: Any,
        *,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """
        Set a workflow event.

        `set_event` sets the `value` of `key` for the current workflow instance ID.
        This `value` can then be retrieved by other functions, using `get_event` below.
        If the event `key` already exists, its `value` is updated.
        This function can only be called from within a workflow.

        Args:
            key(str): The event key / name within the workflow
            value(Any): A serializable value to associate with the key

        """
        check_async("set_event")
        return set_event(
            _get_dbos_instance(),
            snapshot_step_context(),
            key,
            value,
            serialization_type=serialization_type,
        )

    @classmethod
    async def set_event_async(
        cls,
        key: str,
        value: Any,
        *,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """
        Set a workflow event.

        `set_event_async` sets the `value` of `key` for the current workflow instance ID.
        This `value` can then be retrieved by other functions, using `get_event` below.
        If the event `key` already exists, its `value` is updated.
        This function can only be called from within a workflow.

        Args:
            key(str): The event key / name within the workflow
            value(Any): A serializable value to associate with the key

        """
        ctx = snapshot_step_context()
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(
            set_event,
            _get_dbos_instance(),
            ctx,
            key,
            value,
            serialization_type=serialization_type,
        )

    @classmethod
    def get_event(
        cls,
        workflow_id: str,
        key: str,
        timeout_seconds: float = 60,
        *,
        shard_key: Optional[str] = None,
    ) -> Any:
        """
        Return the `value` of a workflow event, waiting for it to occur if necessary.

        `get_event` waits for a corresponding `set_event` by the workflow with ID `workflow_id` with the same `key`.

        Args:
            workflow_id(str): The workflow instance ID that is expected to call `set_event` on `key`
            key(str): The event key / name within the workflow
            timeout_seconds(float): The amount of time to wait, in case `set_event` has not yet been called byt the workflow

        """
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("get_event")
            cur_ctx = snapshot_step_context(reserve_sleep_id=True)
            dbos = _get_dbos_instance()
            if cur_ctx is not None and cur_ctx.is_workflow():
                attributes: TracedAttributes = {
                    "name": "get_event",
                }
                with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
                    timeout_function_id = ctx.curr_step_function_id + 1
                    caller_ctx: GetEventWorkflowContext = {
                        "workflow_uuid": ctx.workflow_id,
                        "function_id": ctx.curr_step_function_id,
                        "timeout_function_id": timeout_function_id,
                    }
                    return dbos._sys_db.get_event(
                        workflow_id, key, timeout_seconds, caller_ctx
                    )
            else:
                return dbos._sys_db.get_event(workflow_id, key, timeout_seconds)

    @classmethod
    async def get_event_async(
        cls,
        workflow_id: str,
        key: str,
        timeout_seconds: float = 60,
        *,
        shard_key: Optional[str] = None,
    ) -> Any:
        """
        Return the `value` of a workflow event, waiting for it to occur if necessary.

        `get_event_async` waits for a corresponding `set_event` by the workflow with ID `workflow_id` with the same `key`.

        Args:
            workflow_id(str): The workflow instance ID that is expected to call `set_event` on `key`
            key(str): The event key / name within the workflow
            timeout_seconds(float): The amount of time to wait, in case `set_event` has not yet been called byt the workflow

        """
        with bind_shard_keys({workflow_id: shard_key}):
            cur_ctx = snapshot_step_context(reserve_sleep_id=True)
            dbos = _get_dbos_instance()
            await cls._configure_asyncio_thread_pool()
            if cur_ctx is not None and cur_ctx.is_workflow():
                attributes: TracedAttributes = {
                    "name": "get_event",
                }
                with EnterDBOSStepCtx(attributes, cur_ctx) as ctx:
                    timeout_function_id = ctx.curr_step_function_id + 1
                    caller_ctx: GetEventWorkflowContext = {
                        "workflow_uuid": ctx.workflow_id,
                        "function_id": ctx.curr_step_function_id,
                        "timeout_function_id": timeout_function_id,
                    }
                    return await dbos._sys_db.get_event_async(
                        workflow_id, key, timeout_seconds, caller_ctx
                    )
            else:
                return await dbos._sys_db.get_event_async(
                    workflow_id, key, timeout_seconds
                )

    @classmethod
    def get_all_events(
        cls, workflow_id: str, *, shard_key: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Get all events currently present for a workflow ID.
        Args:
            workflow_id: The workflow ID for which to get events
        Returns:
            A dictionary mapping event keys to their deserialized values
        """
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("get_all_events")

            def fn() -> Dict[str, Any]:
                return _get_dbos_instance()._sys_db.get_all_events(workflow_id)

            return _get_dbos_instance()._sys_db.call_function_as_step(
                fn, "DBOS.get_events", snapshot_step_context(reserve_sleep_id=False)
            )

    @classmethod
    async def get_all_events_async(
        cls, workflow_id: str, *, shard_key: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Get all events currently present for a workflow ID.
        Args:
            workflow_id: The workflow ID for which to get events
        Returns:
            A dictionary mapping event keys to their deserialized values
        """
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            await cls._configure_asyncio_thread_pool()

            def fn() -> Dict[str, Any]:
                return _get_dbos_instance()._sys_db.get_all_events(workflow_id)

            return await asyncio.to_thread(
                _get_dbos_instance()._sys_db.call_function_as_step,
                fn,
                "DBOS.get_events",
                step_ctx,
            )

    def _auto_upgradable_workflows(self) -> List[str]:
        return self._registry.auto_upgradable_workflows(self._auto_upgrade)

    @classmethod
    def _recover_pending_workflows(
        cls, executor_ids: List[str] = ["local"]
    ) -> List[WorkflowHandle[Any]]:
        """Find all PENDING workflows and recover them. Internal."""
        dbos = _get_dbos_instance()
        return [
            WorkflowHandlePolling(w.workflow_id, dbos, shard_key=w.shard_key)
            for w in recover_executor_workflows(dbos, executor_ids)
        ]

    @classmethod
    def recover_workflows(cls, executor_ids: List[str]) -> List[WorkflowHandle[Any]]:
        """Re-enqueue the given executors' PENDING workflows and return their handles.
        Cannot be called from within a workflow or step."""
        check_async("recover_workflows")
        # Recovery can re-enqueue the calling workflow, fencing it out of its own execution.
        ctx = get_local_dbos_context()
        if ctx is not None and ctx.is_within_workflow():
            raise DBOSException(
                "DBOS.recover_workflows cannot be called from within a workflow or step"
            )
        dbos = _get_dbos_instance()
        return [
            WorkflowHandlePolling(w.workflow_id, dbos, shard_key=w.shard_key)
            for w in recover_executor_workflows(dbos, executor_ids)
        ]

    @classmethod
    async def recover_workflows_async(
        cls, executor_ids: List[str]
    ) -> List[WorkflowHandleAsync[Any]]:
        """Re-enqueue the given executors' PENDING workflows and return their handles.
        Cannot be called from within a workflow or step."""
        # Recovery can re-enqueue the calling workflow, fencing it out of its own execution.
        ctx = get_local_dbos_context()
        if ctx is not None and ctx.is_within_workflow():
            raise DBOSException(
                "DBOS.recover_workflows_async cannot be called from within a workflow or step"
            )
        await cls._configure_asyncio_thread_pool()
        dbos = _get_dbos_instance()
        recovered = await asyncio.to_thread(
            recover_executor_workflows, dbos, executor_ids
        )
        return [
            WorkflowHandleAsyncPolling(w.workflow_id, dbos, shard_key=w.shard_key)
            for w in recovered
        ]

    @classmethod
    def cancel_workflow(
        cls,
        workflow_id: str,
        *,
        cancel_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Cancel a workflow by ID."""
        with bind_shard_keys({workflow_id: shard_key}):
            cls.cancel_workflows([workflow_id], cancel_children=cancel_children)

    @classmethod
    async def cancel_workflow_async(
        cls,
        workflow_id: str,
        *,
        cancel_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Cancel a workflow by ID."""
        with bind_shard_keys({workflow_id: shard_key}):
            await cls.cancel_workflows_async(
                [workflow_id], cancel_children=cancel_children
            )

    @classmethod
    def cancel_workflows(
        cls,
        workflow_ids: List[str],
        *,
        cancel_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Cancel multiple workflows by ID.

        If cancel_children is True, also cancels all child workflows recursively.
        """
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            check_async("cancel_workflows")
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            caller = _calling_workflow_id(step_ctx)

            def fn(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Cancelling workflow(s): {workflow_ids}")
                _get_dbos_instance()._sys_db.cancel_workflows(
                    workflow_ids,
                    cancel_children=cancel_children,
                    caller_workflow_id=caller,
                    conn=c,
                )

            return _write_as_step(step_ctx, "DBOS.cancelWorkflow", fn)

    @classmethod
    async def cancel_workflows_async(
        cls,
        workflow_ids: List[str],
        *,
        cancel_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Cancel multiple workflows by ID.

        If cancel_children is True, also cancels all child workflows recursively.
        """
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            caller = _calling_workflow_id(step_ctx)
            await cls._configure_asyncio_thread_pool()

            def fn(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Cancelling workflow(s): {workflow_ids}")
                _get_dbos_instance()._sys_db.cancel_workflows(
                    workflow_ids,
                    cancel_children=cancel_children,
                    caller_workflow_id=caller,
                    conn=c,
                )

            return await asyncio.to_thread(
                _write_as_step, step_ctx, "DBOS.cancelWorkflow", fn
            )

    @classmethod
    def update_workflow_attributes(
        cls,
        workflow_id: str,
        attributes: Optional[Dict[str, Any]],
        *,
        merge: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Replace the custom attributes attached to a workflow by ID. Pass None to clear all attributes.

        With merge=True, atomically merge the given top-level keys into the existing
        attributes instead: other keys are kept, matching keys (including nested dicts)
        are overwritten, and None values are stored as JSON null. merge=True requires a dict.

        Raises DBOSNonExistentWorkflowError if the workflow does not exist.

        Safe to call from within a workflow: the update is recorded as a step so
        it runs exactly once even if the workflow is recovered.
        """
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("update_workflow_attributes")

            def fn(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Updating attributes of workflow: {workflow_id}")
                _get_dbos_instance()._sys_db.update_workflow_attributes(
                    workflow_id, attributes, merge=merge, conn=c
                )

            return _write_as_step(
                snapshot_step_context(reserve_sleep_id=False),
                "DBOS.updateWorkflowAttributes",
                fn,
            )

    @classmethod
    async def update_workflow_attributes_async(
        cls,
        workflow_id: str,
        attributes: Optional[Dict[str, Any]],
        *,
        merge: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Replace the custom attributes attached to a workflow by ID. Pass None to clear all attributes.

        With merge=True, atomically merge the given top-level keys into the existing
        attributes instead: other keys are kept, matching keys (including nested dicts)
        are overwritten, and None values are stored as JSON null. merge=True requires a dict.

        Raises DBOSNonExistentWorkflowError if the workflow does not exist.

        Safe to call from within a workflow: the update is recorded as a step so
        it runs exactly once even if the workflow is recovered.
        """
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            await cls._configure_asyncio_thread_pool()

            def fn(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Updating attributes of workflow: {workflow_id}")
                _get_dbos_instance()._sys_db.update_workflow_attributes(
                    workflow_id, attributes, merge=merge, conn=c
                )

            return await asyncio.to_thread(
                _write_as_step, step_ctx, "DBOS.updateWorkflowAttributes", fn
            )

    @classmethod
    def delete_workflow(
        cls,
        workflow_id: str,
        *,
        delete_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Delete a workflow and all its associated data by ID. A workflow cannot
        delete itself, nor, with delete_children, an ancestor: that raises ValueError.
        """
        with bind_shard_keys({workflow_id: shard_key}):
            cls.delete_workflows([workflow_id], delete_children=delete_children)

    @classmethod
    async def delete_workflow_async(
        cls,
        workflow_id: str,
        *,
        delete_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Delete a workflow and all its associated data by ID. A workflow cannot
        delete itself, nor, with delete_children, an ancestor: that raises ValueError.
        """
        with bind_shard_keys({workflow_id: shard_key}):
            await cls.delete_workflows_async(
                [workflow_id], delete_children=delete_children
            )

    @classmethod
    def delete_workflows(
        cls,
        workflow_ids: List[str],
        *,
        delete_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Delete multiple workflows and all their associated data by ID.

        If delete_children is True, also deletes all child workflows recursively.

        A workflow cannot delete itself: called from a workflow or one of its steps,
        this raises ValueError if the workflows to delete, or with delete_children
        their descendants, include the calling workflow.
        """
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            check_async("delete_workflows")
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            caller = _calling_workflow_id(step_ctx)

            def fn(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Deleting workflow(s): {workflow_ids}")
                delete_workflow(
                    _get_dbos_instance(),
                    workflow_ids,
                    delete_children=delete_children,
                    caller_workflow_id=caller,
                    conn=c,
                )

            return _write_as_step(step_ctx, "DBOS.deleteWorkflow", fn)

    @classmethod
    async def delete_workflows_async(
        cls,
        workflow_ids: List[str],
        *,
        delete_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Delete multiple workflows and all their associated data by ID.

        If delete_children is True, also deletes all child workflows recursively.

        A workflow cannot delete itself: called from a workflow or one of its steps,
        this raises ValueError if the workflows to delete, or with delete_children
        their descendants, include the calling workflow.
        """
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            caller = _calling_workflow_id(step_ctx)
            await cls._configure_asyncio_thread_pool()

            def fn(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Deleting workflow(s): {workflow_ids}")
                delete_workflow(
                    _get_dbos_instance(),
                    workflow_ids,
                    delete_children=delete_children,
                    caller_workflow_id=caller,
                    conn=c,
                )

            return await asyncio.to_thread(
                _write_as_step, step_ctx, "DBOS.deleteWorkflow", fn
            )

    @classmethod
    async def _configure_asyncio_thread_pool(cls) -> None:
        """
        Configure the thread pool for asyncio.to_thread.

        This function is called before the first call to asyncio.to_thread.
        """
        loop = asyncio.get_running_loop()
        dbos = _get_dbos_instance()
        executor = dbos._executor
        shared = dbos._shared_executor_field
        if shared is None or shared.executor is not executor:
            shared = _SharedExecutor(executor)
            dbos._shared_executor_field = shared
        loop.set_default_executor(shared)

    @classmethod
    def resume_workflow(
        cls,
        workflow_id: str,
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> WorkflowHandle[Any]:
        """Resume a workflow by ID. A workflow cannot resume itself: that raises
        ValueError."""
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("resume_workflow")
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            caller = _calling_workflow_id(step_ctx)

            def fn(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Resuming workflow: {workflow_id}")
                _get_dbos_instance()._sys_db.resume_workflows(
                    [workflow_id],
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    caller_workflow_id=caller,
                    conn=c,
                )

            _write_as_step(step_ctx, "DBOS.resumeWorkflow", fn)
            # The resolved key, so the handle also works outside this binding.
            return WorkflowHandlePolling(
                workflow_id,
                _get_dbos_instance(),
                shard_key=_get_dbos_instance()._sys_db._key_hint(workflow_id),
            )

    @classmethod
    async def resume_workflow_async(
        cls,
        workflow_id: str,
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> WorkflowHandleAsync[Any]:
        """Resume a workflow by ID. A workflow cannot resume itself: that raises
        ValueError."""
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx_res = snapshot_step_context(reserve_sleep_id=False)
            caller = _calling_workflow_id(step_ctx_res)
            await cls._configure_asyncio_thread_pool()

            def fnres(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Resuming workflow: {workflow_id}")
                _get_dbos_instance()._sys_db.resume_workflows(
                    [workflow_id],
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    caller_workflow_id=caller,
                    conn=c,
                )

            await asyncio.to_thread(
                _write_as_step, step_ctx_res, "DBOS.resumeWorkflow", fnres
            )
            # The resolved key, so the handle also works outside this binding.
            return WorkflowHandleAsyncPolling(
                workflow_id,
                _get_dbos_instance(),
                shard_key=_get_dbos_instance()._sys_db._key_hint(workflow_id),
            )

    @classmethod
    def resume_workflows(
        cls,
        workflow_ids: List[str],
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> List[WorkflowHandle[Any]]:
        """Resume multiple workflows by ID. A workflow cannot resume itself: called
        from a workflow or one of its steps, this raises ValueError if workflow_ids
        includes the calling workflow."""
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            check_async("resume_workflows")
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            caller = _calling_workflow_id(step_ctx)

            def fn(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Resuming workflows: {workflow_ids}")
                _get_dbos_instance()._sys_db.resume_workflows(
                    workflow_ids,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    caller_workflow_id=caller,
                    conn=c,
                )

            _write_as_step(step_ctx, "DBOS.resumeWorkflow", fn)
            return [
                WorkflowHandlePolling(wfid, _get_dbos_instance(), shard_key=shard_key)
                for wfid in workflow_ids
            ]

    @classmethod
    async def resume_workflows_async(
        cls,
        workflow_ids: List[str],
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> List[WorkflowHandleAsync[Any]]:
        """Resume multiple workflows by ID. A workflow cannot resume itself: called
        from a workflow or one of its steps, this raises ValueError if workflow_ids
        includes the calling workflow."""
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            step_ctx_res = snapshot_step_context(reserve_sleep_id=False)
            caller = _calling_workflow_id(step_ctx_res)
            await cls._configure_asyncio_thread_pool()

            def fnres(c: Optional[sa.Connection]) -> None:
                dbos_logger.info(f"Resuming workflows: {workflow_ids}")
                _get_dbos_instance()._sys_db.resume_workflows(
                    workflow_ids,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    caller_workflow_id=caller,
                    conn=c,
                )

            await asyncio.to_thread(
                _write_as_step, step_ctx_res, "DBOS.resumeWorkflow", fnres
            )

            return [
                WorkflowHandleAsyncPolling(
                    wfid, _get_dbos_instance(), shard_key=shard_key
                )
                for wfid in workflow_ids
            ]

    @classmethod
    def set_workflow_delay(
        cls,
        workflow_id: str,
        *,
        delay_seconds: Optional[float] = None,
        delay_until_epoch_ms: Optional[int] = None,
        shard_key: Optional[str] = None,
    ) -> None:
        """Set or update the delay on a workflow.

        Provide exactly one of delay_seconds (relative) or delay_until_epoch_ms (absolute).
        Only affects DELAYED workflows.
        """
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("set_workflow_delay")

            def fn(c: Optional[sa.Connection]) -> None:
                _get_dbos_instance()._sys_db.set_workflow_delay(
                    workflow_id,
                    delay_seconds=delay_seconds,
                    delay_until_epoch_ms=delay_until_epoch_ms,
                    conn=c,
                )

            _write_as_step(
                snapshot_step_context(reserve_sleep_id=False),
                "DBOS.setWorkflowDelay",
                fn,
            )

    @classmethod
    async def set_workflow_delay_async(
        cls,
        workflow_id: str,
        *,
        delay_seconds: Optional[float] = None,
        delay_until_epoch_ms: Optional[int] = None,
        shard_key: Optional[str] = None,
    ) -> None:
        """Set or update the delay on a workflow.

        Provide exactly one of delay_seconds (relative) or delay_until_epoch_ms (absolute).
        Only affects DELAYED workflows.
        """
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            await cls._configure_asyncio_thread_pool()

            def fn(c: Optional[sa.Connection]) -> None:
                _get_dbos_instance()._sys_db.set_workflow_delay(
                    workflow_id,
                    delay_seconds=delay_seconds,
                    delay_until_epoch_ms=delay_until_epoch_ms,
                    conn=c,
                )

            await asyncio.to_thread(
                _write_as_step, step_ctx, "DBOS.setWorkflowDelay", fn
            )

    def _rewind_workflow(
        self,
        workflow_id: str,
        start_step: int,
        *,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> None:
        # The system database is rewound last, so a failed rewind can be retried.
        self._drop_rewound_datasource_checkpoints(workflow_id, start_step)
        self._sys_db.rewind_workflow(
            workflow_id,
            start_step,
            application_version=application_version,
            queue_name=queue_name,
            queue_partition_key=queue_partition_key,
        )

    def _drop_rewound_datasource_checkpoints(
        self, workflow_id: str, start_step: int
    ) -> None:
        drop_rewound_datasource_checkpoints(
            self._sys_db,
            self._registry.datasources,
            workflow_id,
            start_step,
            self._background_event_loop.submit_coroutine,
        )

    def _rewind_workflows(
        self,
        workflow_ids: Sequence[str],
        start_steps: Sequence[int],
        *,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> None:
        """Rewind each workflow from its own start step, all or nothing."""
        rewind_workflows(
            self._sys_db,
            self._registry.datasources,
            workflow_ids,
            start_steps,
            application_version=application_version,
            queue_name=queue_name,
            queue_partition_key=queue_partition_key,
            run_coroutine=self._background_event_loop.submit_coroutine,
        )

    @classmethod
    def rewind_workflow(
        cls,
        workflow_id: str,
        *,
        start_step: Optional[int] = None,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> WorkflowHandle[Any]:
        """Rewind a workflow to a step (default: the first). Only a workflow in a
        terminal state can be rewound."""
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("rewind_workflow")
            step = 1 if start_step is None else start_step

            # Datasource checkpoints live outside the system database, so they are
            # dropped before the system database rewind's transaction opens.
            def drop_checkpoints() -> None:
                dbos_logger.info(f"Rewinding workflow: {workflow_id} to step {step}")
                _get_dbos_instance()._drop_rewound_datasource_checkpoints(
                    workflow_id, step
                )

            def fn(c: Optional[sa.Connection]) -> None:
                _get_dbos_instance()._sys_db.rewind_workflow(
                    workflow_id,
                    step,
                    application_version=application_version,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    conn=c,
                )

            _write_as_step(
                snapshot_step_context(reserve_sleep_id=False),
                "DBOS.rewindWorkflow",
                fn,
                before=drop_checkpoints,
            )
            # The resolved key, so the handle also works outside this binding.
            return WorkflowHandlePolling(
                workflow_id,
                _get_dbos_instance(),
                shard_key=_get_dbos_instance()._sys_db._key_hint(workflow_id),
            )

    @classmethod
    async def rewind_workflow_async(
        cls,
        workflow_id: str,
        *,
        start_step: Optional[int] = None,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> WorkflowHandleAsync[Any]:
        """Rewind a workflow to a step (default: the first). Only a workflow in a
        terminal state can be rewound."""
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx_res = snapshot_step_context(reserve_sleep_id=False)
            await cls._configure_asyncio_thread_pool()
            step = 1 if start_step is None else start_step

            # Datasource checkpoints live outside the system database, so they are
            # dropped before the system database rewind's transaction opens.
            def drop_checkpoints() -> None:
                dbos_logger.info(f"Rewinding workflow: {workflow_id} to step {step}")
                _get_dbos_instance()._drop_rewound_datasource_checkpoints(
                    workflow_id, step
                )

            def fnres(c: Optional[sa.Connection]) -> None:
                _get_dbos_instance()._sys_db.rewind_workflow(
                    workflow_id,
                    step,
                    application_version=application_version,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    conn=c,
                )

            await asyncio.to_thread(
                _write_as_step,
                step_ctx_res,
                "DBOS.rewindWorkflow",
                fnres,
                before=drop_checkpoints,
            )
            # The resolved key, so the handle also works outside this binding.
            return WorkflowHandleAsyncPolling(
                workflow_id,
                _get_dbos_instance(),
                shard_key=_get_dbos_instance()._sys_db._key_hint(workflow_id),
            )

    @classmethod
    def fork_workflow(
        cls,
        workflow_id: str,
        start_step: int,
        *,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        replacement_children: Optional[dict[str, str]] = None,
        timeout_seconds: Optional[float] = None,
        shard_key: Optional[str] = None,
    ) -> WorkflowHandle[Any]:
        """Restart a workflow with a new workflow ID from a specific step"""
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("fork_workflow")
            forked_workflow_id = take_fork_workflow_id()

            def fn(c: Optional[sa.Connection]) -> str:
                dbos_logger.info(
                    f"Forking workflow: {workflow_id} from step {start_step}"
                )
                return fork_workflow(
                    _get_dbos_instance()._sys_db,
                    workflow_id,
                    start_step,
                    application_version=application_version,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    replacement_children=replacement_children,
                    timeout_seconds=timeout_seconds,
                    forked_workflow_id=forked_workflow_id,
                    conn=c,
                )

            new_id = _write_as_step(
                snapshot_step_context(reserve_sleep_id=False), "DBOS.forkWorkflow", fn
            )
            # A fork lives under its original's shard key, however the caller supplied it.
            fork_key = _get_dbos_instance()._sys_db._key_hint(workflow_id)
            return cls.retrieve_workflow(new_id, shard_key=fork_key)

    @classmethod
    async def fork_workflow_async(
        cls,
        workflow_id: str,
        start_step: int,
        *,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        replacement_children: Optional[dict[str, str]] = None,
        timeout_seconds: Optional[float] = None,
        shard_key: Optional[str] = None,
    ) -> WorkflowHandleAsync[Any]:
        """Restart a workflow with a new workflow ID from a specific step"""
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx_res = snapshot_step_context(reserve_sleep_id=False)
            step_ctx_ret = snapshot_step_context(reserve_sleep_id=False)
            forked_workflow_id = take_fork_workflow_id()
            await cls._configure_asyncio_thread_pool()

            def fn(c: Optional[sa.Connection]) -> str:
                dbos_logger.info(
                    f"Forking workflow: {workflow_id} from step {start_step}"
                )
                return fork_workflow(
                    _get_dbos_instance()._sys_db,
                    workflow_id,
                    start_step,
                    application_version=application_version,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    replacement_children=replacement_children,
                    timeout_seconds=timeout_seconds,
                    forked_workflow_id=forked_workflow_id,
                    conn=c,
                )

            new_id = await asyncio.to_thread(
                _write_as_step, step_ctx_res, "DBOS.forkWorkflow", fn
            )

            def fnret() -> Optional[WorkflowStatus]:
                return get_workflow(_get_dbos_instance()._sys_db, new_id)

            # A fork lives under its original's shard key, however the caller supplied it.
            fork_key = _get_dbos_instance()._sys_db._key_hint(workflow_id)
            with bind_shard_keys({new_id: fork_key}):
                stat = await asyncio.to_thread(
                    _get_dbos_instance()._sys_db.call_function_as_step,
                    fnret,
                    "DBOS.getStatus",
                    step_ctx_ret,
                )
            if stat is None:
                raise DBOSNonExistentWorkflowError("target", new_id)
            return WorkflowHandleAsyncPolling(
                new_id, _get_dbos_instance(), shard_key=fork_key
            )

    @classmethod
    def import_archived_workflow(
        cls, workflow_id: str, completed_at: int
    ) -> WorkflowHandle[Any]:
        """Copy one archived snapshot of a workflow back into the system database.

        Args:
            workflow_id: The workflow's ID. It must not already be in the system database.
            completed_at: The snapshot to import, as its WorkflowStatus.completed_at (Unix epoch ms). The imported workflow's completed_at is the import time, so retention keeps it for its usual period from now.

        Returns:
            A handle to the imported workflow.

        Raises:
            DBOSWorkflowArchiveNotConfiguredError: If no workflow_archive is configured.
            DBOSNonExistentWorkflowError: If the archive has no such snapshot.
            DBOSWorkflowIDInUseError: If the workflow ID is already in the system database.
        """
        check_async("import_archived_workflow")

        # The snapshot is read before the import's transaction opens.
        insert: List[Callable[[Optional[sa.Connection]], None]] = []

        def read() -> None:
            dbos = _get_dbos_instance()
            dbos_logger.info(f"Importing archived workflow: {workflow_id}")
            insert.append(
                read_archived_workflow(
                    dbos._sys_db, dbos._workflow_archive, workflow_id, completed_at
                )
            )

        def fn(c: Optional[sa.Connection]) -> None:
            insert[-1](c)

        _write_as_step(
            snapshot_step_context(reserve_sleep_id=False),
            "DBOS.importArchivedWorkflow",
            fn,
            before=read,
        )
        return cls.retrieve_workflow(workflow_id)

    @classmethod
    async def import_archived_workflow_async(
        cls, workflow_id: str, completed_at: int
    ) -> WorkflowHandleAsync[Any]:
        """Copy one archived snapshot of a workflow back into the system database.

        Args:
            workflow_id: The workflow's ID. It must not already be in the system database.
            completed_at: The snapshot to import, as its WorkflowStatus.completed_at (Unix epoch ms). The imported workflow's completed_at is the import time, so retention keeps it for its usual period from now.

        Returns:
            A handle to the imported workflow.

        Raises:
            DBOSWorkflowArchiveNotConfiguredError: If no workflow_archive is configured.
            DBOSNonExistentWorkflowError: If the archive has no such snapshot.
            DBOSWorkflowIDInUseError: If the workflow ID is already in the system database.
        """
        # Both steps reserved before any await, so concurrent tasks can't shift their IDs.
        step_ctx_import = snapshot_step_context(reserve_sleep_id=False)
        step_ctx_status = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()

        # The snapshot is read before the import's transaction opens.
        insert: List[Callable[[Optional[sa.Connection]], None]] = []

        def read() -> None:
            dbos = _get_dbos_instance()
            dbos_logger.info(f"Importing archived workflow: {workflow_id}")
            insert.append(
                read_archived_workflow(
                    dbos._sys_db, dbos._workflow_archive, workflow_id, completed_at
                )
            )

        def fn(c: Optional[sa.Connection]) -> None:
            insert[-1](c)

        await asyncio.to_thread(
            _write_as_step,
            step_ctx_import,
            "DBOS.importArchivedWorkflow",
            fn,
            before=read,
        )

        def fnret() -> Optional[WorkflowStatus]:
            return get_workflow(_get_dbos_instance()._sys_db, workflow_id)

        stat = await asyncio.to_thread(
            _get_dbos_instance()._sys_db.call_function_as_step,
            fnret,
            "DBOS.getStatus",
            step_ctx_status,
        )
        if stat is None:
            raise DBOSNonExistentWorkflowError("target", workflow_id)
        return WorkflowHandleAsyncPolling(workflow_id, _get_dbos_instance())

    @classmethod
    def list_workflows(
        cls,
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
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        check_async("list_workflows")

        def fn() -> List[WorkflowStatus]:
            return _get_dbos_instance()._sys_db.list_workflows(
                workflow_ids=workflow_ids,
                status=status,
                start_time=start_time,
                end_time=end_time,
                completed_after=completed_after,
                completed_before=completed_before,
                dequeued_after=dequeued_after,
                dequeued_before=dequeued_before,
                name=name,
                app_version=app_version,
                forked_from=forked_from,
                parent_workflow_id=parent_workflow_id,
                user=user,
                queue_name=queue_name,
                limit=limit,
                offset=offset,
                sort_desc=sort_desc,
                workflow_id_prefix=workflow_id_prefix,
                load_input=load_input,
                load_output=load_output,
                executor_id=executor_id,
                queues_only=queues_only,
                was_forked_from=was_forked_from,
                is_fork=is_fork,
                has_parent=has_parent,
                attributes=attributes,
                schedule_name=schedule_name,
                application_name=application_name,
                shard_key=shard_key,
                parent_shard_key=parent_shard_key,
                object_name=object_name,
                object_id=object_id,
            )

        return _get_dbos_instance()._sys_db.call_function_as_step(
            fn, "DBOS.listWorkflows", snapshot_step_context(reserve_sleep_id=False)
        )

    @classmethod
    async def list_workflows_async(
        cls,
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
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()

        def fn() -> List[WorkflowStatus]:
            return _get_dbos_instance()._sys_db.list_workflows(
                workflow_ids=workflow_ids,
                status=status,
                start_time=start_time,
                end_time=end_time,
                completed_after=completed_after,
                completed_before=completed_before,
                dequeued_after=dequeued_after,
                dequeued_before=dequeued_before,
                name=name,
                app_version=app_version,
                forked_from=forked_from,
                parent_workflow_id=parent_workflow_id,
                user=user,
                queue_name=queue_name,
                limit=limit,
                offset=offset,
                sort_desc=sort_desc,
                workflow_id_prefix=workflow_id_prefix,
                load_input=load_input,
                load_output=load_output,
                executor_id=executor_id,
                queues_only=queues_only,
                was_forked_from=was_forked_from,
                is_fork=is_fork,
                has_parent=has_parent,
                attributes=attributes,
                schedule_name=schedule_name,
                application_name=application_name,
                shard_key=shard_key,
                parent_shard_key=parent_shard_key,
                object_name=object_name,
                object_id=object_id,
            )

        return await asyncio.to_thread(
            _get_dbos_instance()._sys_db.call_function_as_step,
            fn,
            "DBOS.listWorkflows",
            step_ctx,
        )

    @classmethod
    def list_queued_workflows(
        cls,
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
        is_fork: Optional[bool] = None,
        has_parent: Optional[bool] = None,
        attributes: Optional[Dict[str, Any]] = None,
        application_name: Optional[str | list[str]] = None,
        shard_key: Optional[str | list[str]] = None,
        parent_shard_key: Optional[str | list[str]] = None,
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        check_async("list_queued_workflows")

        def fn() -> List[WorkflowStatus]:
            return _get_dbos_instance()._sys_db.list_workflows(
                workflow_ids=workflow_ids,
                status=status,
                start_time=start_time,
                end_time=end_time,
                completed_after=completed_after,
                completed_before=completed_before,
                dequeued_after=dequeued_after,
                dequeued_before=dequeued_before,
                name=name,
                app_version=app_version,
                forked_from=forked_from,
                parent_workflow_id=parent_workflow_id,
                user=user,
                queue_name=queue_name,
                limit=limit,
                offset=offset,
                sort_desc=sort_desc,
                workflow_id_prefix=workflow_id_prefix,
                load_input=load_input,
                load_output=load_output,
                executor_id=executor_id,
                queues_only=True,
                is_fork=is_fork,
                has_parent=has_parent,
                attributes=attributes,
                application_name=application_name,
                shard_key=shard_key,
                parent_shard_key=parent_shard_key,
                object_name=object_name,
                object_id=object_id,
            )

        return _get_dbos_instance()._sys_db.call_function_as_step(
            fn,
            "DBOS.listQueuedWorkflows",
            snapshot_step_context(reserve_sleep_id=False),
        )

    @classmethod
    async def list_queued_workflows_async(
        cls,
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
        is_fork: Optional[bool] = None,
        has_parent: Optional[bool] = None,
        attributes: Optional[Dict[str, Any]] = None,
        application_name: Optional[str | list[str]] = None,
        shard_key: Optional[str | list[str]] = None,
        parent_shard_key: Optional[str | list[str]] = None,
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()

        def fn() -> List[WorkflowStatus]:
            return _get_dbos_instance()._sys_db.list_workflows(
                workflow_ids=workflow_ids,
                status=status,
                start_time=start_time,
                end_time=end_time,
                completed_after=completed_after,
                completed_before=completed_before,
                dequeued_after=dequeued_after,
                dequeued_before=dequeued_before,
                name=name,
                app_version=app_version,
                forked_from=forked_from,
                parent_workflow_id=parent_workflow_id,
                user=user,
                queue_name=queue_name,
                limit=limit,
                offset=offset,
                sort_desc=sort_desc,
                workflow_id_prefix=workflow_id_prefix,
                load_input=load_input,
                load_output=load_output,
                executor_id=executor_id,
                queues_only=True,
                is_fork=is_fork,
                has_parent=has_parent,
                attributes=attributes,
                application_name=application_name,
                shard_key=shard_key,
                parent_shard_key=parent_shard_key,
                object_name=object_name,
                object_id=object_id,
            )

        return await asyncio.to_thread(
            _get_dbos_instance()._sys_db.call_function_as_step,
            fn,
            "DBOS.listQueuedWorkflows",
            step_ctx,
        )

    @classmethod
    def list_workflow_steps(
        cls,
        workflow_id: str,
        *,
        load_output: bool = True,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        shard_key: Optional[str] = None,
    ) -> List[StepInfo]:
        with bind_shard_keys({workflow_id: shard_key}):
            check_async("list_workflow_steps")

            def fn() -> List[StepInfo]:
                return _get_dbos_instance()._sys_db.list_workflow_steps(
                    workflow_id, load_output=load_output, limit=limit, offset=offset
                )

            return _get_dbos_instance()._sys_db.call_function_as_step(
                fn,
                "DBOS.listWorkflowSteps",
                snapshot_step_context(reserve_sleep_id=False),
            )

    @classmethod
    async def list_workflow_steps_async(
        cls,
        workflow_id: str,
        *,
        load_output: bool = True,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        shard_key: Optional[str] = None,
    ) -> List[StepInfo]:
        with bind_shard_keys({workflow_id: shard_key}):
            step_ctx = snapshot_step_context(reserve_sleep_id=False)
            await cls._configure_asyncio_thread_pool()

            def fn() -> List[StepInfo]:
                return _get_dbos_instance()._sys_db.list_workflow_steps(
                    workflow_id, load_output=load_output, limit=limit, offset=offset
                )

            return await asyncio.to_thread(
                _get_dbos_instance()._sys_db.call_function_as_step,
                fn,
                "DBOS.listWorkflowSteps",
                step_ctx,
            )

    # ── Schedule API ──────────────────────────────────────────────

    @classmethod
    def create_schedule(
        cls,
        *,
        schedule_name: str,
        workflow_fn: ScheduledWorkflow,
        schedule: str,
        context: Any = None,
        automatic_backfill: bool = False,
        cron_timezone: Optional[str] = None,
        queue_name: Optional[str] = None,
        shard_key: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> None:
        """
        Create a cron schedule that periodically invokes a workflow function.

        The workflow receives the scheduled execution time and a context object
        as its arguments. If called from within a workflow, the operation is
        recorded as a step.

        Args:
            schedule_name: Unique name identifying this schedule.
            workflow_fn: The workflow function to invoke. Must accept ``(datetime, context)``.
            schedule: A cron expression (supports seconds with 6 fields).
            context: A context object passed as the second argument to every invocation. Defaults to ``None``.
            automatic_backfill: If ``True``, on startup the scheduler will automatically backfill missed executions since the last time the schedule fired. Defaults to ``False``.
            cron_timezone: IANA timezone name (e.g. ``"America/New_York"``) in which to evaluate the cron expression. Defaults to ``None`` (UTC).
            queue_name: Optional name of a declared queue to enqueue scheduled workflows to. If ``None``, uses the internal queue. Defaults to ``None``.
            queue_partition_key: Partition key to enqueue scheduled workflows under; requires ``queue_name``.

        Raises:
            DBOSException: If the cron expression is invalid, the workflow is not registered, the queue is not declared, or a schedule with the same name already exists
        """
        sched = cls._build_schedule(
            schedule_name=schedule_name,
            workflow_fn=workflow_fn,
            schedule=schedule,
            context=context,
            automatic_backfill=automatic_backfill,
            cron_timezone=cron_timezone,
            queue_name=queue_name,
            shard_key=shard_key,
            queue_partition_key=queue_partition_key,
        )
        cls._create_schedule(snapshot_step_context(reserve_sleep_id=False), sched)

    @classmethod
    def _build_schedule(
        cls,
        *,
        schedule_name: str,
        workflow_fn: ScheduledWorkflow,
        schedule: str,
        context: Any,
        automatic_backfill: bool,
        cron_timezone: Optional[str],
        queue_name: Optional[str],
        shard_key: Optional[str],
        queue_partition_key: Optional[str] = None,
    ) -> WorkflowSchedule:
        """Validate a schedule against the code and build its row. Reads no database
        state, so the checks give the same answer when a workflow replays."""
        if not croniter.is_valid(schedule, second_at_beginning=True):
            raise DBOSException(f"Invalid cron schedule: '{schedule}'")
        dbos = _get_dbos_instance()
        workflow_name, workflow_class_name, object_name, object_id = _schedule_target(
            dbos, workflow_fn
        )
        check_schedule_partition(None, queue_name, queue_partition_key)
        if cron_timezone is not None:
            try:
                ZoneInfo(cron_timezone)
            except (KeyError, Exception):
                raise DBOSException(f"Invalid timezone: '{cron_timezone}'")
        return WorkflowSchedule(
            schedule_id=generate_uuid(),
            schedule_name=schedule_name,
            workflow_name=workflow_name,
            workflow_class_name=workflow_class_name,
            schedule=schedule,
            status="ACTIVE",
            context=dbos._sys_db.serializer.serialize(context),
            last_fired_at=None,
            automatic_backfill=automatic_backfill,
            cron_timezone=cron_timezone,
            queue_name=queue_name,
            application_name=GlobalParams.app_name,
            shard_key=shard_key,
            object_name=object_name,
            object_id=object_id,
            queue_partition_key=queue_partition_key,
        )

    @classmethod
    def _create_schedule(
        cls, step_ctx: Optional[DBOSContext], sched: WorkflowSchedule
    ) -> None:
        dbos = _get_dbos_instance()
        queue_name = sched["queue_name"]

        def create(c: sa.Connection) -> None:
            # The queue check reads the database, so in a workflow it runs inside the step:
            # a replay returns the recorded outcome even if the queue was since deleted.
            queue = (
                (
                    dbos._registry.internal_queue_map.get(queue_name)
                    or dbos._sys_db.get_queue(queue_name, conn=c)
                )
                if queue_name is not None
                else None
            )
            if queue_name is not None and queue is None:
                raise DBOSException(
                    f"Queue '{queue_name}' is not declared. Please create the queue before using it in a schedule."
                )
            check_schedule_partition(
                queue, queue_name, sched.get("queue_partition_key")
            )
            dbos._sys_db.create_schedule(sched, conn=c)

        if step_ctx and step_ctx.is_workflow():
            with EnterDBOSStepCtx({"name": "createSchedule"}, step_ctx) as step:
                dbos._sys_db.call_txn_as_step(
                    step.workflow_id,
                    step.curr_step_function_id,
                    "DBOS.createSchedule",
                    create,
                )
        else:
            with dbos._sys_db.engine.begin() as c:
                create(c)

    @classmethod
    def list_schedules(
        cls,
        *,
        status: Optional[Union[str, List[str]]] = None,
        workflow_name: Optional[Union[str, List[str]]] = None,
        schedule_name_prefix: Optional[Union[str, List[str]]] = None,
        application_name: Optional[Union[str, List[str]]] = None,
    ) -> List["WorkflowSchedule"]:
        """
        Return all registered workflow schedules, optionally filtered.

        Args:
            status: Filter by status (e.g. ``"ACTIVE"``) or a list of statuses
            workflow_name: Filter by workflow name or a list of names
            schedule_name_prefix: Filter by schedule name prefix or a list of prefixes
            application_name: List only schedules owned by these applications.
                By default, only list this application's schedules.
        """
        return cls._list_schedules(
            snapshot_step_context(reserve_sleep_id=False),
            status=status,
            workflow_name=workflow_name,
            schedule_name_prefix=schedule_name_prefix,
            application_name=application_name,
        )

    @classmethod
    def _list_schedules(
        cls,
        step_ctx: Optional[DBOSContext],
        *,
        status: Optional[Union[str, List[str]]],
        workflow_name: Optional[Union[str, List[str]]],
        schedule_name_prefix: Optional[Union[str, List[str]]],
        application_name: Optional[Union[str, List[str]]],
    ) -> List["WorkflowSchedule"]:
        dbos = _get_dbos_instance()
        if step_ctx and step_ctx.is_workflow():
            with EnterDBOSStepCtx({"name": "listSchedules"}, step_ctx) as step:
                schedules = dbos._sys_db.call_txn_as_step(
                    step.workflow_id,
                    step.curr_step_function_id,
                    "DBOS.listSchedules",
                    lambda c: dbos._sys_db.list_schedules(
                        status=status,
                        workflow_name=workflow_name,
                        schedule_name_prefix=schedule_name_prefix,
                        application_name=application_name,
                        conn=c,
                    ),
                )
        else:
            schedules = dbos._sys_db.list_schedules(
                status=status,
                workflow_name=workflow_name,
                schedule_name_prefix=schedule_name_prefix,
                application_name=application_name,
            )
        for s in schedules:
            s["context"] = safe_deserialize_schedule_context(
                dbos._sys_db.serializer,
                s["schedule_name"],
                serialized_context=s["context"],
            )
        return schedules

    @classmethod
    def get_schedule(cls, name: str) -> Optional["WorkflowSchedule"]:
        """Return the schedule with the given name, or ``None`` if it does not exist."""
        return cls._get_schedule(snapshot_step_context(reserve_sleep_id=False), name)

    @classmethod
    def _get_schedule(
        cls, step_ctx: Optional[DBOSContext], name: str
    ) -> Optional["WorkflowSchedule"]:
        dbos = _get_dbos_instance()
        if step_ctx and step_ctx.is_workflow():
            with EnterDBOSStepCtx({"name": "getSchedule"}, step_ctx) as step:
                schedule = dbos._sys_db.call_txn_as_step(
                    step.workflow_id,
                    step.curr_step_function_id,
                    "DBOS.getSchedule",
                    lambda c: dbos._sys_db.get_schedule(name, conn=c),
                )
        else:
            schedule = dbos._sys_db.get_schedule(name)
        if schedule is not None:
            schedule["context"] = safe_deserialize_schedule_context(
                dbos._sys_db.serializer,
                schedule["schedule_name"],
                serialized_context=schedule["context"],
            )
        return schedule

    @classmethod
    def delete_schedule(cls, name: str) -> None:
        """Delete the schedule with the given name. No-op if it does not exist."""
        cls._delete_schedule(snapshot_step_context(reserve_sleep_id=False), name)

    @classmethod
    def _delete_schedule(cls, step_ctx: Optional[DBOSContext], name: str) -> None:
        dbos = _get_dbos_instance()
        if step_ctx and step_ctx.is_workflow():
            with EnterDBOSStepCtx({"name": "deleteSchedule"}, step_ctx) as step:
                dbos._sys_db.call_txn_as_step(
                    step.workflow_id,
                    step.curr_step_function_id,
                    "DBOS.deleteSchedule",
                    lambda c: dbos._sys_db.delete_schedule(name, conn=c),
                )
        else:
            dbos._sys_db.delete_schedule(name)

    @classmethod
    async def create_schedule_async(
        cls,
        *,
        schedule_name: str,
        workflow_fn: ScheduledWorkflow,
        schedule: str,
        context: Any = None,
        automatic_backfill: bool = False,
        cron_timezone: Optional[str] = None,
        queue_name: Optional[str] = None,
        shard_key: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> None:
        """Async version of :meth:`create_schedule`."""
        sched = cls._build_schedule(
            schedule_name=schedule_name,
            workflow_fn=workflow_fn,
            schedule=schedule,
            context=context,
            automatic_backfill=automatic_backfill,
            cron_timezone=cron_timezone,
            queue_name=queue_name,
            shard_key=shard_key,
            queue_partition_key=queue_partition_key,
        )
        # Take the step ID on the event loop, so concurrent tasks number their steps in call order.
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(cls._create_schedule, step_ctx, sched)

    @classmethod
    async def list_schedules_async(
        cls,
        *,
        status: Optional[Union[str, List[str]]] = None,
        workflow_name: Optional[Union[str, List[str]]] = None,
        schedule_name_prefix: Optional[Union[str, List[str]]] = None,
        application_name: Optional[Union[str, List[str]]] = None,
    ) -> List["WorkflowSchedule"]:
        """Async version of :meth:`list_schedules`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        return await asyncio.to_thread(
            lambda: cls._list_schedules(
                step_ctx,
                status=status,
                workflow_name=workflow_name,
                schedule_name_prefix=schedule_name_prefix,
                application_name=application_name,
            )
        )

    @classmethod
    async def get_schedule_async(cls, name: str) -> Optional["WorkflowSchedule"]:
        """Async version of :meth:`get_schedule`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        return await asyncio.to_thread(cls._get_schedule, step_ctx, name)

    @classmethod
    async def delete_schedule_async(cls, name: str) -> None:
        """Async version of :meth:`delete_schedule`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(cls._delete_schedule, step_ctx, name)

    @classmethod
    def pause_schedule(cls, name: str) -> None:
        """Pause the schedule with the given name. A paused schedule does not fire."""
        cls._pause_schedule(snapshot_step_context(reserve_sleep_id=False), name)

    @classmethod
    async def pause_schedule_async(cls, name: str) -> None:
        """Async version of :meth:`pause_schedule`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(cls._pause_schedule, step_ctx, name)

    @classmethod
    def _pause_schedule(cls, step_ctx: Optional[DBOSContext], name: str) -> None:
        dbos = _get_dbos_instance()
        if step_ctx and step_ctx.is_workflow():
            with EnterDBOSStepCtx({"name": "pauseSchedule"}, step_ctx) as step:
                dbos._sys_db.call_txn_as_step(
                    step.workflow_id,
                    step.curr_step_function_id,
                    "DBOS.pauseSchedule",
                    lambda c: dbos._sys_db.pause_schedule(name, conn=c),
                )
        else:
            dbos._sys_db.pause_schedule(name)

    @classmethod
    def resume_schedule(cls, name: str) -> None:
        """Resume a paused schedule so it begins firing again."""
        cls._resume_schedule(snapshot_step_context(reserve_sleep_id=False), name)

    @classmethod
    async def resume_schedule_async(cls, name: str) -> None:
        """Async version of :meth:`resume_schedule`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(cls._resume_schedule, step_ctx, name)

    @classmethod
    def _resume_schedule(cls, step_ctx: Optional[DBOSContext], name: str) -> None:
        dbos = _get_dbos_instance()
        if step_ctx and step_ctx.is_workflow():
            with EnterDBOSStepCtx({"name": "resumeSchedule"}, step_ctx) as step:
                dbos._sys_db.call_txn_as_step(
                    step.workflow_id,
                    step.curr_step_function_id,
                    "DBOS.resumeSchedule",
                    lambda c: dbos._sys_db.resume_schedule(name, conn=c),
                )
        else:
            dbos._sys_db.resume_schedule(name)

    @classmethod
    def apply_schedules(
        cls,
        schedules: List[ScheduleInput],
    ) -> None:
        """
        Atomically create or replace a set of schedules.

        Args:
            schedules: A list of schedule inputs, each containing the required fields ``schedule_name``, ``workflow_fn``, and ``schedule`` (cron), plus optional fields including ``context``.

        Raises:
            DBOSException: If called from within a workflow, a cron expression is invalid, or a workflow is not registered
        """
        ctx = snapshot_step_context(reserve_sleep_id=False)
        if ctx and ctx.is_workflow():
            raise DBOSException(
                "DBOS.apply_schedules cannot be called from within a workflow"
            )
        dbos = _get_dbos_instance()
        to_apply: List[WorkflowSchedule] = []
        for i, entry in enumerate(schedules):
            if "schedule_name" not in entry:
                raise DBOSException(
                    f"Schedule entry {i} is missing required field 'schedule_name'"
                )
            if "workflow_fn" not in entry:
                raise DBOSException(
                    f"Schedule entry {i} is missing required field 'workflow_fn'"
                )
            if "schedule" not in entry:
                raise DBOSException(
                    f"Schedule entry {i} is missing required field 'schedule'"
                )
            cron = entry["schedule"]
            if not croniter.is_valid(cron, second_at_beginning=True):
                raise DBOSException(f"Invalid cron schedule: '{cron}'")
            cron_timezone = entry.get("cron_timezone")
            if cron_timezone is not None:
                try:
                    ZoneInfo(cron_timezone)
                except Exception:
                    raise DBOSException(f"Invalid timezone: '{cron_timezone}'")
            workflow_name, workflow_class_name, object_name, object_id = (
                _schedule_target(dbos, entry["workflow_fn"])
            )
            entry_queue_name = entry.get("queue_name")
            entry_partition_key = entry.get("queue_partition_key")
            entry_queue = (
                (
                    dbos._registry.internal_queue_map.get(entry_queue_name)
                    or dbos._sys_db.get_queue(entry_queue_name)
                )
                if entry_queue_name is not None
                else None
            )
            if entry_queue_name is not None and entry_queue is None:
                raise DBOSException(
                    f"Queue '{entry_queue_name}' is not declared. Please create the queue before using it in a schedule."
                )
            check_schedule_partition(entry_queue, entry_queue_name, entry_partition_key)
            to_apply.append(
                WorkflowSchedule(
                    schedule_id=generate_uuid(),
                    schedule_name=entry["schedule_name"],
                    workflow_name=workflow_name,
                    workflow_class_name=workflow_class_name,
                    schedule=cron,
                    status="ACTIVE",
                    context=dbos._sys_db.serializer.serialize(entry.get("context")),
                    last_fired_at=None,
                    automatic_backfill=entry.get("automatic_backfill", False),
                    cron_timezone=cron_timezone,
                    queue_name=entry_queue_name,
                    application_name=GlobalParams.app_name,
                    shard_key=entry.get("shard_key"),
                    object_name=object_name,
                    object_id=object_id,
                    queue_partition_key=entry_partition_key,
                )
            )
        with dbos._sys_db.engine.begin() as c:
            # Sorted, so concurrent writers lock schedule rows in one order.
            for sched in sorted(to_apply, key=lambda s: s["schedule_name"]):
                dbos._sys_db.upsert_schedule(sched, conn=c)

    @classmethod
    async def apply_schedules_async(
        cls,
        schedules: List[ScheduleInput],
    ) -> None:
        """Async version of :meth:`apply_schedules`."""
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(cls.apply_schedules, schedules)

    @classmethod
    def backfill_schedule(
        cls, schedule_name: str, start: datetime, end: datetime
    ) -> List[WorkflowHandle[None]]:
        """
        Enqueue all executions of a schedule that would have run between ``start`` and ``end``.

        Each execution uses the same deterministic workflow ID as the live scheduler,
        so already-executed times are skipped. Must not be called from within a workflow.

        Args:
            schedule_name(str): Name of an existing schedule
            start(datetime): Start of the backfill window (exclusive)
            end(datetime): End of the backfill window (exclusive)

        Returns:
            A list of workflow handles for each enqueued execution.

        Raises:
            DBOSException: If called from within a workflow or the schedule does not exist
        """
        ctx = snapshot_step_context(reserve_sleep_id=False)
        if ctx and ctx.is_workflow():
            raise DBOSException(
                "DBOS.backfill_schedule cannot be called from within a workflow"
            )
        dbos = _get_dbos_instance()
        workflow_ids = backfill_schedule(dbos._sys_db, schedule_name, start, end)
        shard_key = schedule_shard_key(dbos._sys_db, schedule_name)
        return [
            WorkflowHandlePolling(wf_id, dbos, shard_key=shard_key)
            for wf_id in workflow_ids
        ]

    @classmethod
    def trigger_schedule(cls, schedule_name: str) -> WorkflowHandle[None]:
        """
        Immediately enqueue the scheduled workflow at the current time.

        Must not be called from within a workflow.

        Args:
            schedule_name(str): Name of an existing schedule

        Returns:
            A workflow handle for the enqueued execution.

        Raises:
            DBOSException: If called from within a workflow or the schedule does not exist
        """
        ctx = snapshot_step_context(reserve_sleep_id=False)
        if ctx and ctx.is_workflow():
            raise DBOSException(
                "DBOS.trigger_schedule cannot be called from within a workflow"
            )
        dbos = _get_dbos_instance()
        workflow_id = trigger_schedule(dbos._sys_db, schedule_name)
        return WorkflowHandlePolling(
            workflow_id,
            dbos,
            shard_key=schedule_shard_key(dbos._sys_db, schedule_name),
        )

    # ── Application Version API ─────────────────────────────────

    @classmethod
    def list_application_versions(cls) -> List[VersionInfo]:
        """Return all application versions ordered by timestamp descending."""
        return cls._list_application_versions(
            snapshot_step_context(reserve_sleep_id=False)
        )

    @classmethod
    def _list_application_versions(
        cls, step_ctx: Optional[DBOSContext]
    ) -> List[VersionInfo]:
        sys_db = _get_dbos_instance()._sys_db
        return sys_db.call_function_as_step(
            _retried_as_step(sys_db, step_ctx, sys_db.list_application_versions),
            "DBOS.listApplicationVersions",
            step_ctx,
        )

    @classmethod
    def get_latest_application_version(cls) -> VersionInfo:
        """Return the latest application version."""
        return cls._get_latest_application_version(
            snapshot_step_context(reserve_sleep_id=False)
        )

    @classmethod
    def _get_latest_application_version(
        cls, step_ctx: Optional[DBOSContext]
    ) -> VersionInfo:
        sys_db = _get_dbos_instance()._sys_db
        return sys_db.call_function_as_step(
            sys_db.get_latest_application_version,
            "DBOS.getLatestApplicationVersion",
            step_ctx,
        )

    @classmethod
    def set_latest_application_version(
        cls, version_name: str, *, application_name: Optional[str] = None
    ) -> None:
        """Set a version as the latest by updating its timestamp to now.

        :param application_name: The application to act as. Defaults to this
            caller's. Version names are global, so promoting one registered by
            a different application raises.
        """
        cls._set_latest_application_version(
            snapshot_step_context(reserve_sleep_id=False),
            version_name,
            application_name,
        )

    @classmethod
    def _set_latest_application_version(
        cls,
        step_ctx: Optional[DBOSContext],
        version_name: str,
        application_name: Optional[str],
    ) -> None:
        dbos = _get_dbos_instance()

        def promote(c: Optional[sa.Connection] = None) -> None:
            dbos._sys_db.update_application_version_timestamp(
                version_name,
                int(time.time() * 1000),
                application_name=application_name,
                conn=c,
            )

        if step_ctx and step_ctx.is_workflow():
            # The promotion commits atomically with its checkpoint, so a replay does not promote again.
            with EnterDBOSStepCtx(
                {"name": "setLatestApplicationVersion"}, step_ctx
            ) as step:
                dbos._sys_db.call_txn_as_step(
                    step.workflow_id,
                    step.curr_step_function_id,
                    "DBOS.setLatestApplicationVersion",
                    promote,
                )
        else:
            promote()

    @classmethod
    async def list_application_versions_async(cls) -> List[VersionInfo]:
        """Async version of :meth:`list_application_versions`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        return await asyncio.to_thread(cls._list_application_versions, step_ctx)

    @classmethod
    async def get_latest_application_version_async(cls) -> VersionInfo:
        """Async version of :meth:`get_latest_application_version`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        return await asyncio.to_thread(cls._get_latest_application_version, step_ctx)

    @classmethod
    async def set_latest_application_version_async(
        cls, version_name: str, *, application_name: Optional[str] = None
    ) -> None:
        """Async version of :meth:`set_latest_application_version`."""
        step_ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(
            cls._set_latest_application_version,
            step_ctx,
            version_name,
            application_name,
        )

    @classproperty
    def application_version(cls) -> str:
        return GlobalParams.app_version

    @classproperty
    def executor_id(cls) -> str:
        return GlobalParams.executor_id

    @classproperty
    def logger(cls) -> Logger:
        """Return the DBOS `Logger` for the current context."""
        return dbos_logger  # TODO get from context if appropriate...

    @classproperty
    def workflow_id(cls) -> Optional[str]:
        """Return the ID of the currently executing workflow. If a workflow is not executing, return None."""
        ctx = get_local_dbos_context()
        if ctx and ctx.is_within_workflow():
            return ctx.workflow_id
        else:
            return None

    @classproperty
    def shard_key(cls) -> Optional[str]:
        """Return the shard key of the currently executing workflow. If a workflow is not executing, or the system database is unsharded, return None."""
        ctx = get_local_dbos_context()
        if ctx and ctx.is_within_workflow():
            return ctx.shard_key
        else:
            return None

    @classproperty
    def step_id(cls) -> Optional[int]:
        """Return the step ID for the currently executing step. This is a unique identifier of the current step within the workflow. If a step is not currently executing, return None."""
        ctx = get_local_dbos_context()
        if ctx and ctx.is_step():
            return ctx.function_id
        else:
            return None

    @classproperty
    def step_status(cls) -> Optional[StepStatus]:
        """Return the status of the currently executing step. If a step is not currently executing, return None."""
        ctx = get_local_dbos_context()
        if ctx and ctx.is_step():
            return ctx.step_status
        else:
            return None

    @classproperty
    def span(cls) -> Optional["Span"]:
        """Return the tracing `Span` associated with the current context."""
        ctx = assert_current_dbos_context()
        span = ctx.get_current_active_span()
        return span

    @classproperty
    def authenticated_user(cls) -> Optional[str]:
        """Return the current authenticated user, if any, associated with the current context."""
        return get_authentication(assert_current_dbos_context()).user

    @classproperty
    def authenticated_roles(cls) -> Optional[List[str]]:
        """Return the roles granted to the current authenticated user, if any, associated with the current context."""
        return get_authentication(assert_current_dbos_context()).roles

    @classproperty
    def assumed_role(cls) -> Optional[str]:
        """Return the role currently assumed by the authenticated user, if any, associated with the current context."""
        return get_authentication(assert_current_dbos_context()).assumed_role

    @classmethod
    def set_authentication(
        cls, authenticated_user: Optional[str], authenticated_roles: Optional[List[str]]
    ) -> None:
        """Set the current authenticated user and granted roles into the current context."""
        set_current_authentication(authenticated_user, authenticated_roles)

    @classmethod
    def write_stream(
        cls,
        key: str,
        value: Any,
        *,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """
        Write a value to a stream.

        Args:
            key(str): The stream key / name within the workflow
            value(Any): A serializable value to write to the stream

        """
        check_async("write_stream")
        ctx = snapshot_step_context(reserve_sleep_id=False)
        write_stream(
            _get_dbos_instance(), ctx, key, value, serialization_type=serialization_type
        )

    @classmethod
    def close_stream(cls, key: str) -> None:
        """
        Close a stream.

        Args:
            key(str): The stream key / name within the workflow

        """
        check_async("close_stream")
        ctx = snapshot_step_context(reserve_sleep_id=False)
        close_stream(_get_dbos_instance(), ctx, key)

    @classmethod
    def read_stream(
        cls,
        workflow_id: str,
        key: str,
        *,
        offset: int = 0,
        polling_interval_sec: Optional[float] = None,
        timeout_seconds: Optional[float] = None,
        shard_key: Optional[str] = None,
    ) -> Generator[Any, Any, None]:
        """
        Read values from a stream as a generator.

        This function reads values from a stream identified by the workflow_id and key,
        yielding each value in order until the stream is closed or the workflow terminates.

        Args:
            workflow_id(str): The workflow instance ID that owns the stream
            key(str): The stream key / name within the workflow
            offset(int): The offset to start reading from (defaults to 0, the start of the stream)
            polling_interval_sec(float, optional): Polling interval in seconds when waiting for new values when not using LISTEN/NOTIFY.
                Must be at least 0.001. Defaults to the configured notification_listener_polling_interval_sec (1.0 if not configured).
            timeout_seconds(float, optional): How long to wait for each value before raising DBOSStreamTimeoutError.

        Yields:
            Any: Each value in the stream until the stream is closed

        """
        check_async("read_stream")
        yield from read_stream(
            _get_dbos_instance()._sys_db,
            workflow_id,
            key,
            offset=offset,
            polling_interval=polling_interval_sec,
            timeout_seconds=timeout_seconds,
            shard_key=shard_key,
        )

    @classmethod
    def read_stream_offset(
        cls,
        workflow_id: str,
        key: str,
        offset: int,
        *,
        polling_interval_sec: Optional[float] = None,
        timeout_seconds: Optional[float] = None,
        shard_key: Optional[str] = None,
    ) -> Any:
        """
        Read the single value at one offset of a stream, waiting for it to be written.

        Args:
            workflow_id(str): The workflow instance ID that owns the stream
            key(str): The stream key / name within the workflow
            offset(int): The offset to read
            polling_interval_sec(float, optional): Polling interval in seconds when waiting for the value when not using LISTEN/NOTIFY.
                Must be at least 0.001. Defaults to the configured notification_listener_polling_interval_sec (1.0 if not configured).
            timeout_seconds(float, optional): How long to wait for the value before raising DBOSStreamTimeoutError.
                Defaults to None, waiting indefinitely.

        Returns:
            Any: The value at the offset

        Raises:
            DBOSStreamTimeoutError: If the timeout passes, or the stream ends before reaching the offset

        """
        check_async("read_stream_offset")
        return read_stream_offset(
            _get_dbos_instance()._sys_db,
            workflow_id,
            key,
            offset,
            polling_interval=polling_interval_sec,
            timeout_seconds=timeout_seconds,
            shard_key=shard_key,
        )

    @classmethod
    async def read_stream_offset_async(
        cls,
        workflow_id: str,
        key: str,
        offset: int,
        *,
        polling_interval_sec: Optional[float] = None,
        timeout_seconds: Optional[float] = None,
        shard_key: Optional[str] = None,
    ) -> Any:
        """
        Read the single value at one offset of a stream, waiting for it to be written.

        Args:
            workflow_id(str): The workflow instance ID that owns the stream
            key(str): The stream key / name within the workflow
            offset(int): The offset to read
            polling_interval_sec(float, optional): Polling interval in seconds when waiting for the value when not using LISTEN/NOTIFY.
                Must be at least 0.001. Defaults to the configured notification_listener_polling_interval_sec (1.0 if not configured).
            timeout_seconds(float, optional): How long to wait for the value before raising DBOSStreamTimeoutError.
                Defaults to None, waiting indefinitely.

        Returns:
            Any: The value at the offset

        Raises:
            DBOSStreamTimeoutError: If the timeout passes, or the stream ends before reaching the offset

        """
        await cls._configure_asyncio_thread_pool()
        return await read_stream_offset_async(
            _get_dbos_instance()._sys_db,
            workflow_id,
            key,
            offset,
            polling_interval=polling_interval_sec,
            timeout_seconds=timeout_seconds,
            shard_key=shard_key,
        )

    @classmethod
    async def write_stream_async(
        cls,
        key: str,
        value: Any,
        *,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """
        Write a value to a stream asynchronously.

        Args:
            key(str): The stream key / name within the workflow
            value(Any): A serializable value to write to the stream

        """
        ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(
            lambda: write_stream(
                _get_dbos_instance(),
                ctx,
                key,
                value,
                serialization_type=serialization_type,
            )
        )

    @classmethod
    async def close_stream_async(cls, key: str) -> None:
        """
        Close a stream asynchronously.

        Args:
            key(str): The stream key / name within the workflow

        """
        ctx = snapshot_step_context(reserve_sleep_id=False)
        await cls._configure_asyncio_thread_pool()
        await asyncio.to_thread(lambda: close_stream(_get_dbos_instance(), ctx, key))

    @classmethod
    async def read_stream_async(
        cls,
        workflow_id: str,
        key: str,
        *,
        offset: int = 0,
        polling_interval_sec: Optional[float] = None,
        timeout_seconds: Optional[float] = None,
        shard_key: Optional[str] = None,
    ) -> AsyncGenerator[Any, None]:
        """
        Read values from a stream as an async generator.

        This function reads values from a stream identified by the workflow_id and key,
        yielding each value in order until the stream is closed or the workflow terminates.

        Args:
            workflow_id(str): The workflow instance ID that owns the stream
            key(str): The stream key / name within the workflow
            offset(int): The offset to start reading from (defaults to 0, the start of the stream)
            polling_interval_sec(float, optional): Polling interval in seconds when waiting for new values when not using LISTEN/NOTIFY.
                Must be at least 0.001. Defaults to the configured notification_listener_polling_interval_sec (1.0 if not configured).
            timeout_seconds(float, optional): How long to wait for each value before raising DBOSStreamTimeoutError.

        Yields:
            Any: Each value in the stream until the stream is closed

        """
        await cls._configure_asyncio_thread_pool()
        values = read_stream_async(
            _get_dbos_instance()._sys_db,
            workflow_id,
            key,
            offset=offset,
            polling_interval=polling_interval_sec,
            timeout_seconds=timeout_seconds,
            shard_key=shard_key,
        )
        try:
            async for value in values:
                yield value
        finally:
            # Close rather than abandon, so the listener is unregistered here and not at collection.
            await values.aclose()

    @classmethod
    def patch(cls, patch_name: str) -> bool:
        check_async("patch")
        ctx = get_local_dbos_context()
        if ctx is None or not ctx.is_workflow():
            raise DBOSException("DBOS.patch must be called from a workflow")
        workflow_id = ctx.workflow_id
        function_id = ctx.function_id
        patch_name = f"DBOS.patch-{patch_name}"
        patched = _get_dbos_instance()._sys_db.patch(
            workflow_id=workflow_id, function_id=function_id + 1, patch_name=patch_name
        )
        # If the patch was applied, increment function ID
        if patched:
            ctx.function_id += 1
        return patched

    @classmethod
    async def patch_async(cls, patch_name: str) -> bool:
        ctx = get_local_dbos_context()
        if ctx is None or not ctx.is_workflow():
            raise DBOSException("DBOS.patch_async must be called from a workflow")
        workflow_id = ctx.workflow_id
        patch_name = f"DBOS.patch-{patch_name}"
        sys_db = _get_dbos_instance()._sys_db
        # Unlike DBOS.patch, this cannot simply read the database and then
        # consume a checkpoint position: sibling tasks in the same async
        # workflow may reserve positions while this coroutine is off the
        # event loop, and any such interleaving makes the position of the
        # patch marker--and therefore replay--dependent on task scheduling.
        # Probe the database in a thread, then revalidate and reserve the
        # position on the event loop, failing loudly if a sibling task
        # interleaved with the probe.
        function_id = ctx.function_id
        checkpoint = await asyncio.to_thread(
            lambda: sys_db.get_checkpoint_at_or_after(
                workflow_id=workflow_id, function_id=function_id + 1
            )
        )
        # No awaits may occur between this check and the reservation below,
        # so the slice is atomic on the event loop.
        if ctx.function_id != function_id:
            raise DBOSPatchNondeterminismError(
                workflow_id,
                patch_name,
                "DBOS.patch_async was called concurrently with other operations "
                "in the same workflow, so the position of its marker would "
                "depend on task scheduling; call it from sequential workflow code",
            )
        if checkpoint is not None and checkpoint != (function_id + 1, patch_name):
            # Pre-patch replay: run the old code, consuming no position.
            return False
        # Reserve the next checkpoint position.
        ctx.function_id += 1
        if checkpoint is not None:
            # Replay: the patch marker is already in history.
            return True
        # New execution: record the marker at the reserved position. No
        # sibling task can write to it because every checkpoint operation
        # reserves its position on the event loop before writing.
        return await asyncio.to_thread(
            lambda: sys_db.patch(
                workflow_id=workflow_id,
                function_id=function_id + 1,
                patch_name=patch_name,
            )
        )

    @classmethod
    def deprecate_patch(cls, patch_name: str) -> bool:
        check_async("deprecate_patch")
        ctx = get_local_dbos_context()
        if ctx is None or not ctx.is_workflow():
            raise DBOSException("DBOS.deprecate_patch must be called from a workflow")
        workflow_id = ctx.workflow_id
        function_id = ctx.function_id
        patch_name = f"DBOS.patch-{patch_name}"
        patch_exists = _get_dbos_instance()._sys_db.deprecate_patch(
            workflow_id=workflow_id, function_id=function_id + 1, patch_name=patch_name
        )
        # If the patch is already in history, increment function ID
        if patch_exists:
            ctx.function_id += 1
        return True

    @classmethod
    async def deprecate_patch_async(cls, patch_name: str) -> bool:
        ctx = get_local_dbos_context()
        if ctx is None or not ctx.is_workflow():
            raise DBOSException(
                "DBOS.deprecate_patch_async must be called from a workflow"
            )
        workflow_id = ctx.workflow_id
        patch_name = f"DBOS.patch-{patch_name}"
        sys_db = _get_dbos_instance()._sys_db
        # See patch_async for why the probe and the reservation are separated.
        function_id = ctx.function_id
        checkpoint_name = await asyncio.to_thread(
            lambda: sys_db.get_checkpoint_name(
                workflow_id=workflow_id, function_id=function_id + 1
            )
        )
        if ctx.function_id != function_id:
            raise DBOSPatchNondeterminismError(
                workflow_id,
                patch_name,
                "DBOS.deprecate_patch_async was called concurrently with other "
                "operations in the same workflow, so the position of its marker "
                "would depend on task scheduling; call it from sequential "
                "workflow code",
            )
        # If the patch is already in history, consume its position;
        # otherwise consume nothing and introduce no new marker.
        if checkpoint_name == patch_name:
            ctx.function_id += 1
        return True

    @classproperty
    def tracer(self) -> DBOSTracer:
        """Return the DBOS OpenTelemetry tracer."""
        return dbos_tracer

    @classmethod
    def listen_queues(cls, queues: Sequence[str]) -> None:
        """
        Configure this DBOS process to only listen to (dequeue workflows from) specific queues.

        Must be called before launch, so queues are named rather than passed as
        objects: registering a queue requires a launched DBOS.

        Args:
            queues: The names of the queues to listen to.
        """
        dbos = _get_dbos_instance()
        if dbos._launched:
            raise DBOSException("listen_queues called after DBOS is launched")
        if dbos._listening_queues is not None:
            raise DBOSException("listen_queues called more than once")
        dbos._listening_queues = list(queues)

    @classmethod
    def alert_handler(
        cls, func: Callable[[str, str, Dict[str, str]], None]
    ) -> Callable[[str, str, Dict[str, str]], None]:
        """
        Decorate a function to handle alerts received from Conductor.

        The handler function will be called with three arguments:
        - name: The alert name
        - message: The alert message
        - metadata: A dictionary of string key-value pairs with additional alert information

        Example:

            @DBOS.alert_handler
            def my_handler(name: str, message: str, metadata: Dict[str, str]) -> None:
                print(f"Received alert: {name}")

        Args:
            func: The handler function to register
        """
        dbos = _get_dbos_instance()
        if dbos._launched:
            raise DBOSException("alert_handler must be defined before DBOS is launched")
        if dbos._alert_handler is not None:
            raise DBOSException(
                "An alert_handler is already defined. You can only declare one alert_handler."
            )
        dbos._alert_handler = func
        return func


class WorkflowHandle(Generic[R], Protocol):
    """
    Handle to a workflow function.

    `WorkflowHandle` represents a current or previous workflow function invocation,
    allowing its status and result to be accessed.

    Attributes:
        workflow_id(str): Workflow ID of the function invocation

    """

    def __init__(self, workflow_id: str) -> None: ...

    workflow_id: str
    shard_key: Optional[str]

    def get_workflow_id(self) -> str:
        """Return the applicable workflow ID."""
        ...

    def get_result(
        self,
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> R:
        """Return the result of the workflow function invocation, waiting if necessary.

        With `suspend=True` (Transact Enterprise), a wait parks the calling workflow in the database
        instead of holding a thread; the awaited workflow's completion re-enqueues it.
        """
        ...

    def get_status(self) -> WorkflowStatus:
        """Return the current workflow function invocation status as `WorkflowStatus`."""
        ...


class WorkflowHandleAsync(Generic[R], Protocol):
    """
    Handle to a workflow function.

    `WorkflowHandleAsync` represents a current or previous workflow function invocation,
    allowing its status and result to be accessed.

    Attributes:
        workflow_id(str): Workflow ID of the function invocation

    """

    def __init__(self, workflow_id: str) -> None: ...

    workflow_id: str
    shard_key: Optional[str]

    def get_workflow_id(self) -> str:
        """Return the applicable workflow ID."""
        ...

    async def get_result(
        self,
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> R:
        """Return the result of the workflow function invocation, waiting if necessary.

        With `suspend=True` (Transact Enterprise), a wait parks the calling workflow in the database
        instead of holding a thread; the awaited workflow's completion re-enqueues it.
        """
        ...

    async def get_status(self) -> WorkflowStatus:
        """Return the current workflow function invocation status as `WorkflowStatus`."""
        ...


class DBOSConfiguredInstance:
    """
    Base class for classes containing DBOS member functions.

    When a class contains DBOS functions that access instance state, the DBOS workflow
    executor needs a name for the instance.  This name is recorded in the database, and
    used to refer to the proper instance upon recovery.

    Use `DBOSConfiguredInstance` to specify the instance name and register the instance
    with the DBOS workflow executor.

    Attributes:
        config_name(str):  Instance name

    """

    def __init__(self, config_name: str) -> None:
        self.config_name = config_name
        _get_or_create_dbos_registry().register_instance(self)


def _wait_all_keys(
    handles: Iterable[Union[WorkflowHandle[Any], WorkflowHandleAsync[Any]]],
) -> Dict[str, Optional[str]]:
    """Deduplicate the polling set but never silently change a shard binding."""
    keys: Dict[str, Optional[str]] = {}
    for handle in handles:
        key = keys.setdefault(handle.workflow_id, handle.shard_key)
        if key != handle.shard_key:
            raise ValueError("Conflicting shard keys for the same workflow ID")
    return keys

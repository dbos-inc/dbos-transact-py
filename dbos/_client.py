import asyncio
import inspect
import threading
import time
from dataclasses import replace
from datetime import datetime
from functools import wraps
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Callable,
    Coroutine,
    Dict,
    Generator,
    Generic,
    List,
    Optional,
    Sequence,
    TypeVar,
    Union,
    cast,
)
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from sqlalchemy.orm import Session

# Re-exported: EnqueueOptions is public as dbos.EnqueueOptions but is shared with _core.
from dbos._context import (
    DBOSContext,
    child_workflow_id,
    get_local_dbos_context,
    refuse_in_workflow_body,
    snapshot_step_context,
)
from dbos._core import (
    DEFAULT_POLLING_INTERVAL,
    read_stream,
    read_stream_async,
    read_stream_offset,
    read_stream_offset_async,
)
from dbos._enqueue_options import EnqueueOptions as EnqueueOptions
from dbos._enqueue_options import (
    build_enqueue_status,
    insert_enqueue_status,
    validate_object_options,
)
from dbos._logger import dbos_logger
from dbos._queue import (
    Queue,
    QueueConflictResolution,
    QueueRateLimit,
    log_queue,
)
from dbos._shard_keys import bind_shard_keys
from dbos._sys_db import SystemDatabase
from dbos._utils import check_async, generate_uuid

if TYPE_CHECKING:
    from dbos._dbos import WorkflowHandle, WorkflowHandleAsync

from croniter import croniter

from dbos import _enterprise
from dbos._dbos_config import is_valid_database_url
from dbos._enterprise import ExternalStorage, ExternalStorageFactory
from dbos._error import (
    DBOSException,
    DBOSExternalStoreNotConfiguredError,
    DBOSNonExistentWorkflowError,
)
from dbos._external_storage import (
    ExternalObjectRef,
    ExternalStore,
    check_external_stores,
)
from dbos._scheduler import (
    backfill_schedule,
    check_schedule_partition,
    schedule_shard_key,
    trigger_schedule,
)
from dbos._serialization import (
    DefaultSerializer,
    Serializer,
    WorkflowSerializationFormat,
    safe_deserialize_schedule_context,
)
from dbos._sys_db import (
    DEFAULT_RENAME_BATCH_SIZE,
    ApplicationRowCounts,
    ClientScheduleInput,
    SendMessage,
    StepInfo,
    SystemDatabase,
    VersionInfo,
    WorkflowSchedule,
    WorkflowStatus,
    WorkflowStatusInternal,
    db_retry,
)
from dbos._workflow_archive import WorkflowArchive, import_archived_workflow
from dbos._workflow_commands import (
    fork_workflow,
    get_workflow,
    take_fork_workflow_id,
)

R = TypeVar("R", covariant=True)  # A generic type for workflow return values
T = TypeVar("T")


F = TypeVar("F", bound=Callable[..., Any])

_ENQUEUE_STEP = "DBOSClient.enqueue"
_READ_STREAM_STEP = "DBOSClient.readStream"


def _retried_in_workflow(sys_db: SystemDatabase, fn: Callable[[], T]) -> T:
    ctx = get_local_dbos_context()
    if ctx is not None and ctx.is_within_workflow():
        return db_retry(sys_db=sys_db)(fn)()
    return fn()


def _client_step_context(sync_method: Optional[str]) -> Optional[DBOSContext]:
    """Reserve a step of the calling workflow, or return None outside a workflow body."""
    ctx = get_local_dbos_context()
    if ctx is None or not ctx.is_workflow():
        return None
    if sync_method is not None:
        # An async workflow's body runs on the event loop every other coroutine shares.
        check_async(sync_method)
    return snapshot_step_context()


def _client_child_workflow_id(ctx: DBOSContext, child_key: Optional[str]) -> str:
    # The child may land in another application's database, so its default ID carries the caller's application name.
    from dbos._dbos import _get_dbos_instance

    base = child_workflow_id(ctx.workflow_id, ctx.function_id, ctx.shard_key, child_key)
    app_name = _get_dbos_instance()._sys_db.app_name
    return f"{app_name}:{base}" if app_name else base


def _run_client_step(
    ctx: Optional[DBOSContext],
    step_name: str,
    fn: Callable[[], T],
) -> T:
    if ctx is None:
        return fn()
    from dbos._dbos import _get_dbos_instance

    return _get_dbos_instance()._sys_db.call_function_as_step(fn, step_name, ctx)


async def _run_client_step_async(
    ctx: Optional[DBOSContext],
    step_name: str,
    fn: Callable[[], Coroutine[Any, Any, T]],
) -> T:
    if ctx is None:
        return await fn()
    from dbos._dbos import _get_dbos_instance

    return await _get_dbos_instance()._sys_db.call_coroutine_as_step(fn, step_name, ctx)


def _send_idempotency_key(
    app_name: Optional[str],
    workflow_id: str,
    shard_key: Optional[str],
    function_id: int,
    index: int,
) -> str:
    sender = (
        workflow_id
        if shard_key is None
        else f"{len(shard_key)}:{shard_key}:{workflow_id}"
    )
    key = f"{sender}::{function_id}::{index}"
    return f"{app_name}:{key}" if app_name else key


def _with_send_keys(
    ctx: Optional[DBOSContext], messages: List[SendMessage]
) -> List[SendMessage]:
    # Keys each unkeyed message after the client step, so a step run again sends nothing new.
    if ctx is None:
        return messages
    from dbos._dbos import _get_dbos_instance

    app_name = _get_dbos_instance()._sys_db.app_name
    return [
        (
            m
            if m.idempotency_key is not None
            else replace(
                m,
                idempotency_key=_send_idempotency_key(
                    app_name, ctx.workflow_id, ctx.shard_key, ctx.function_id, i
                ),
            )
        )
        for i, m in enumerate(messages)
    ]


def _client_step(
    step_name: str,
    *,
    encode: Optional[Callable[[Any], Any]] = None,
    decode: Optional[Callable[[Any, Any, bool], Any]] = None,
) -> Callable[[F], F]:
    """Run a client method as a step when it is called from a workflow body. The step
    records encode(result), and the method returns decode(self, recorded, is_async)."""

    def decorator(func: F) -> F:
        if inspect.iscoroutinefunction(func):

            @wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                ctx = _client_step_context(None)
                if ctx is None:
                    return await func(*args, **kwargs)

                async def call() -> Any:
                    result = await func(*args, **kwargs)
                    return encode(result) if encode else result

                recorded = await _run_client_step_async(ctx, step_name, call)
                return decode(args[0], recorded, True) if decode else recorded

            return cast(F, async_wrapper)

        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            ctx = _client_step_context(func.__name__)
            if ctx is None:
                return func(*args, **kwargs)

            def call() -> Any:
                result = func(*args, **kwargs)
                return encode(result) if encode else result

            recorded = _run_client_step(ctx, step_name, call)
            return decode(args[0], recorded, False) if decode else recorded

        return cast(F, wrapper)

    return decorator


def _client_bound_step(
    step_name: str,
    to_record: Callable[[Any], Any],
    from_record: Callable[["DBOSClient", Any, bool], Any],
    *,
    many: bool = False,
) -> Callable[[F], F]:
    """Wrap _client_step into encode/decode logic for methods that
    can't serialize natively in a durable step outcome."""

    def encode(result: Any) -> Any:
        if result is None:
            return None
        return [to_record(o) for o in result] if many else to_record(result)

    def decode(client: "DBOSClient", recorded: Any, is_async: bool) -> Any:
        if recorded is None:
            return None
        if many:
            return [from_record(client, r, is_async) for r in recorded]
        return from_record(client, recorded, is_async)

    return _client_step(step_name, encode=encode, decode=decode)


def _handle_from_record(client: "DBOSClient", recorded: Any, is_async: bool) -> Any:
    workflow_id, shard_key = recorded
    if client._conductor is not None:
        return client._conductor.workflow_handle(
            workflow_id, shard_key=shard_key, is_async=is_async
        )
    handle_class = (
        WorkflowHandleClientAsyncPolling if is_async else WorkflowHandleClientPolling
    )
    return handle_class(workflow_id, client._sys_db, shard_key=shard_key)


def _client_handle_step(step_name: str, *, many: bool = False) -> Callable[[F], F]:
    """A _client_step for a method returning workflow handles: the step records the
    workflow IDs and shard keys."""
    return _client_bound_step(
        step_name,
        lambda h: [h.workflow_id, h.shard_key],
        _handle_from_record,
        many=many,
    )


def _client_queue_step(step_name: str, *, many: bool = False) -> Callable[[F], F]:
    """A _client_step for a method returning queues: the step records each queue's
    configuration. Like any database-backed queue, a rebuilt one reads its configuration
    from the database on access."""
    return _client_bound_step(
        step_name,
        lambda q: q._to_checkpoint(),
        lambda client, recorded, is_async: Queue._from_checkpoint(
            recorded, client_system_database=client._sys_db
        ),
        many=many,
    )


class WorkflowHandleClientPolling(Generic[R]):

    def __init__(
        self, workflow_id: str, sys_db: SystemDatabase, shard_key: Optional[str] = None
    ):
        self.workflow_id = workflow_id
        self._sys_db = sys_db
        self.shard_key = shard_key

    def get_workflow_id(self) -> str:
        return self.workflow_id

    @_client_step("DBOSClient.getResult")
    def get_result(
        self,
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> R:
        check_async(
            "WorkflowHandle.get_result",
            alternative="WorkflowHandleAsync.get_result",
            warn=True,
        )
        if suspend:
            raise DBOSException("A DBOSClient handle cannot suspend")
        with bind_shard_keys({self.workflow_id: self.shard_key}):
            res: R = self._sys_db.await_workflow_result(
                self.workflow_id, polling_interval_sec
            )
        return res

    @_client_step("DBOSClient.getStatus")
    def get_status(self) -> WorkflowStatus:
        check_async(
            "WorkflowHandle.get_status",
            alternative="WorkflowHandleAsync.get_status",
            warn=True,
        )
        with bind_shard_keys({self.workflow_id: self.shard_key}):
            status = get_workflow(self._sys_db, self.workflow_id)
        if status is None:
            raise DBOSNonExistentWorkflowError("target", self.workflow_id)
        return status


class WorkflowHandleClientAsyncPolling(Generic[R]):

    def __init__(
        self, workflow_id: str, sys_db: SystemDatabase, shard_key: Optional[str] = None
    ):
        self.workflow_id = workflow_id
        self._sys_db = sys_db
        self.shard_key = shard_key

    def get_workflow_id(self) -> str:
        return self.workflow_id

    @_client_step("DBOSClient.getResult")
    async def get_result(
        self,
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
        suspend: bool = False,
    ) -> R:
        if suspend:
            raise DBOSException("A DBOSClient handle cannot suspend")
        with bind_shard_keys({self.workflow_id: self.shard_key}):
            res: R = await self._sys_db.await_workflow_result_async(
                self.workflow_id, polling_interval_sec
            )
        return res

    @_client_step("DBOSClient.getStatus")
    async def get_status(self) -> WorkflowStatus:
        with bind_shard_keys({self.workflow_id: self.shard_key}):
            status = await asyncio.to_thread(
                get_workflow, self._sys_db, self.workflow_id
            )
        if status is None:
            raise DBOSNonExistentWorkflowError("target", self.workflow_id)
        return status


# Client system DB pool size; polling reads default to half of it (see PollingLimiter).
DEFAULT_CLIENT_POOL_SIZE = 5


def _validate_schedule_target(
    object_name: Optional[str],
    object_id: Optional[str],
    workflow_class_name: Optional[str],
    queue_name: Optional[str],
    queue_partition_key: Optional[str],
) -> None:
    validate_object_options(object_name, object_id, workflow_class_name, None)
    if queue_partition_key is not None and queue_name is None:
        raise DBOSException("A schedule's queue_partition_key requires a queue_name")


class DBOSClient:

    def __init__(
        self,
        *,
        system_database_url: Optional[str] = None,
        system_database_engine: Optional[sa.Engine] = None,
        dbos_system_schema: Optional[str] = "dbos",
        serializer: Serializer = DefaultSerializer(),
        system_database_pool_size: Optional[int] = None,
        system_database_polling_concurrency: Optional[int] = None,
        use_listen_notify: bool = False,
        application_name: Optional[str] = None,
        lazy: bool = False,
        retry_connection_errors: bool = True,
        observability_query_timeout_sec: Optional[float] = None,
        sys_db_idle_transaction_timeout_sec: Optional[float] = None,
        sharding: bool = False,
        external_stores: Optional[Sequence[ExternalStore]] = None,
        workflow_archive: Optional[WorkflowArchive] = None,
        conductor_url: Optional[str] = None,
        conductor_key: Optional[str] = None,
    ):
        """Create a client for interacting with a DBOS application from outside it.

        The client talks only to the system database, so it can enqueue workflows,
        send messages, read events and streams, and manage workflows, queues, and
        schedules without registering or running any workflow code itself. It
        connects on construction and raises if the system database is
        unreachable, unless it is created with lazy=True.

        Unlike DBOS itself, the client never runs schema migrations: the system
        database must already have been created by a DBOS application.

        Args:
            system_database_url (str): Connection string for the DBOS system database.
            system_database_engine (sa.Engine): A custom system database engine. If provided, the client uses it as-is instead of creating one, the database URL and pool size arguments are ignored, and destroy() does not dispose of it.
            dbos_system_schema (str): Schema name for DBOS system tables. Defaults to "dbos". Must match the schema the application uses.
            serializer (Serializer): A custom serializer and deserializer for program data the client reads from and writes to the system database. Must match the application's serializer.
            system_database_pool_size (int): System database pool size. Defaults to 5.
            system_database_polling_concurrency (int): Maximum number of DB-backed polling reads (from wait operations such as get_result, get_event, and read_stream) that may run concurrently against the system database pool. Defaults to half the system database pool size (minimum 1). Set to a non-positive value to disable the limiter.
            use_listen_notify (bool): Whether to run a listener thread so get_event and read_stream are woken by notifications rather than polling the database. Defaults to False. Only enable this if the system database was created with use_listen_notify=True (the DBOS default).
            application_name (str): The application this client acts on behalf of. Always set this when several applications share this system database, so workflows, schedules, and queues created by this client are owned by that application.
            lazy (bool): Whether to defer connecting until the client is first used. Defaults to False, meaning the connection is checked on construction. Call check_connection() or check_connection_async() to check it explicitly. Cannot be combined with use_listen_notify, whose listener connects immediately.
            retry_connection_errors (bool): Whether an operation that loses its database connection blocks and retries until the connection recovers. Defaults to True. Set to False to raise instead, so an unreachable database surfaces as an error rather than a wait. It has no effect with a conductor_key: a request that cannot get through to the application raises, and is never made again.
            observability_query_timeout_sec (float): Statement timeout, in seconds, for read-only observability queries against the system database. Defaults to 30.0.
            sys_db_idle_transaction_timeout_sec (float): Postgres idle_in_transaction_session_timeout, in seconds, for the system database connections this client creates. Defaults to 60.0. Set to a non-positive value to leave the server's setting in place. Not applied to a custom system_database_engine.
            external_stores (List[ExternalStore]): The object stores for store_external_object and load_external_object, matching the application's. If there are multiple, store_external_object must specify one with store_id. Requires Transact Enterprise.
            workflow_archive (WorkflowArchive): The application's workflow archive, if it has one.
            conductor_key (str): An API key for DBOS Conductor. Pass this in to reach the application through Conductor instead of its system database. Mutually exclusive with system_database_url and system_database_engine. Requires application_name and Transact Enterprise.
            conductor_url (str): The websockets URL for your DBOS Conductor service. Only set if you're self-hosting Conductor. Requires conductor_key.

        Raises:
            Exception: If the system database cannot be reached, unless lazy is True.
            DBOSException: If both lazy and use_listen_notify are set.
        """
        if lazy and use_listen_notify:
            raise DBOSException(
                "A DBOSClient cannot be both lazy and use_listen_notify: the notification listener connects immediately."
            )
        self._serializer = serializer
        self._sys_db_field: Optional[SystemDatabase] = None
        self._conductor: Optional[_enterprise.ConductorClient] = None
        self._external_storage_field: Optional[ExternalStorage] = None
        self._workflow_archive: Optional[WorkflowArchive] = None
        self._notification_listener_thread: Optional[threading.Thread] = None
        if conductor_key is not None or conductor_url is not None:
            if system_database_url is not None or system_database_engine is not None:
                raise DBOSException(
                    "A DBOSClient takes either a conductor_key or a system database, not both."
                )
            if conductor_key is None or application_name is None:
                raise DBOSException(
                    "A DBOSClient connecting through Conductor requires a conductor_key and an application_name."
                )
            if (
                use_listen_notify
                or sharding
                or external_stores
                or workflow_archive is not None
            ):
                raise DBOSException(
                    "use_listen_notify, sharding, external_stores and workflow_archive are not supported with a conductor_key."
                )
            if conductor_url is None:
                conductor_url = _enterprise.default_conductor_url()
            self._conductor = _enterprise.load(
                _enterprise.CONDUCTOR_CLIENT
            ).ConductorClient(
                app_name=application_name,
                conductor_url=conductor_url,
                conductor_key=conductor_key,
                serializer=self._serializer,
            )
            if not lazy:
                try:
                    self._conductor.check_connection()
                except BaseException:
                    self._conductor.stop()
                    raise
            return
        if system_database_engine:
            if "sqlite" in system_database_engine.dialect.name:
                system_database_url = "sqlite:///custom_system_database_engine.sqlite"
            else:
                system_database_url = "postgresql://custom:system@database/engine"
        else:
            if system_database_url is None:
                raise DBOSException(
                    "A DBOSClient requires a system_database_url or a system_database_engine."
                )
            assert is_valid_database_url(system_database_url)
        stores = check_external_stores(external_stores)
        # Refused before connecting, as DBOS refuses it at launch.
        if sharding and workflow_archive is not None:
            raise DBOSException(
                "Workflow archiving is not supported on a sharded system database"
            )
        # Loaded before any connection exists, so a missing package leaves nothing to clean up.
        external_storage_factory: Optional[ExternalStorageFactory] = None
        if stores:
            external_storage_factory = _enterprise.load(
                _enterprise.EXTERNAL_STORAGE.description
            ).ExternalStorage
        # We only create database connections but do not run migrations
        self._sys_db_field = SystemDatabase.create(
            system_database_url=system_database_url,
            engine_kwargs={
                "connect_args": {"application_name": "dbos_transact_client"},
                "pool_timeout": 30,
                "max_overflow": 0,
                "pool_size": (
                    system_database_pool_size
                    if system_database_pool_size is not None
                    else DEFAULT_CLIENT_POOL_SIZE
                ),
                "pool_pre_ping": True,
            },
            engine=system_database_engine,
            schema=dbos_system_schema,
            serializer=serializer,
            executor_id=None,
            use_listen_notify=use_listen_notify,
            polling_concurrency=system_database_polling_concurrency,
            app_name=application_name,
            retry_connection_errors=retry_connection_errors,
            observability_query_timeout_sec=observability_query_timeout_sec,
            idle_transaction_timeout_sec=sys_db_idle_transaction_timeout_sec,
            sharding=sharding,
        )
        if workflow_archive is not None and self._sys_db._is_cockroach:
            self._sys_db.destroy()
            raise DBOSException("Workflow archiving is not supported on CockroachDB")
        # Cancels through the client queue their workflows for the application's archiver.
        self._sys_db.archive_completions = workflow_archive is not None
        self._workflow_archive = workflow_archive
        if external_storage_factory is not None:
            self._external_storage_field = external_storage_factory(
                self._sys_db, stores=stores, serializer=serializer
            )
        if not lazy:
            self._sys_db.check_connection()
            if use_listen_notify:
                # Without this thread, get_event polls the database on every wait instead.
                self._notification_listener_thread = threading.Thread(
                    target=self._sys_db.run_notification_listener,
                    daemon=True,
                )
                self._notification_listener_thread.start()

    @property
    def _sys_db(self) -> SystemDatabase:
        if self._sys_db_field is None:
            raise DBOSException(
                "This operation is not supported by a DBOSClient created with a conductor_key."
            )
        return self._sys_db_field

    def check_connection(self) -> None:
        """Verify the client can reach the system database or Conductor, raising if it cannot. Call it from a step, not a workflow."""
        refuse_in_workflow_body("DBOSClient.check_connection")
        check_async("DBOSClient.check_connection", warn=True)
        if self._conductor is not None:
            self._conductor.check_connection()
            return
        self._sys_db.check_connection()

    async def check_connection_async(self) -> None:
        """Verify the client can reach the system database or Conductor, raising if it cannot. Call it from a step, not a workflow."""
        refuse_in_workflow_body("DBOSClient.check_connection_async")
        if self._conductor is not None:
            await asyncio.to_thread(self._conductor.check_connection)
            return
        await asyncio.to_thread(self._sys_db.check_connection)

    def destroy(self) -> None:
        if self._conductor is not None:
            self._conductor.stop()
            return
        if self._notification_listener_thread is not None:
            # Close the listener connection first so its blocking wait breaks and it can exit.
            self._sys_db.stop_background_processes()
            self._notification_listener_thread.join(timeout=10.0)
            if self._notification_listener_thread.is_alive():
                dbos_logger.warning(
                    "Notification listener thread did not exit within timeout"
                )
            self._notification_listener_thread = None
        self._sys_db.destroy()

    def _build_enqueue_status(
        self, options: EnqueueOptions, *args: Any, **kwargs: Any
    ) -> tuple[str, WorkflowStatusInternal]:
        workflow_id, status = build_enqueue_status(
            options, self._serializer, args, kwargs
        )
        if status["application_name"] is None:
            # Fall back to the client's own application, if it was given one.
            status["application_name"] = self._sys_db.app_name
        return workflow_id, status

    def _enqueue_from(
        self,
        parent: Optional[DBOSContext],
        options: EnqueueOptions,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> str:
        # Generated once, so a retried insert recognizes a row it already committed.
        creator_xid = generate_uuid()
        if parent is not None:
            from dbos._dbos import _get_dbos_instance

            # Named after the parent's step, so the step recognizes its own row when it runs again.
            app_name = _get_dbos_instance()._sys_db.app_name
            creator_xid = f"{app_name or ''}:{parent.shard_key or ''}:{parent.workflow_id}:{parent.function_id}"
        if self._conductor is not None:
            return self._conductor.enqueue(
                options,
                args,
                kwargs,
                parent_workflow_id=parent.workflow_id if parent is not None else None,
                parent_shard_key=parent.shard_key if parent is not None else None,
                creator_xid=creator_xid,
            )
        workflow_id, status = self._build_enqueue_status(options, *args, **kwargs)
        parent_keys: Dict[str, Optional[str]] = {}
        if parent is not None:
            status["parent_workflow_id"] = parent.workflow_id
            parent_keys[parent.workflow_id] = parent.shard_key
        with bind_shard_keys(parent_keys):
            return insert_enqueue_status(self._sys_db, status, options, creator_xid)

    def _enqueue_step(
        self,
        parent: Optional[DBOSContext],
        options: EnqueueOptions,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> str:
        """Enqueue a workflow. From a workflow body, the enqueue is a step of the calling
        workflow that records the enqueued workflow as its child."""
        if parent is None:
            return self._enqueue_from(None, options, args, kwargs)
        from dbos._dbos import _get_dbos_instance

        sys_db = _get_dbos_instance()._sys_db
        recorded = sys_db.check_operation_execution(
            parent.workflow_id, parent.function_id, _ENQUEUE_STEP
        )
        if recorded is not None:
            sys_db._raise_recorded_error(recorded)
            assert recorded["child_workflow_id"] is not None
            return recorded["child_workflow_id"]
        started_at_epoch_ms = int(time.time() * 1000)
        try:
            # Enqueue on the remote
            workflow_id = self._enqueue_from(parent, options, args, kwargs)
        except Exception as e:
            sys_db._record_operation_error(
                parent.workflow_id,
                parent.function_id,
                _ENQUEUE_STEP,
                started_at_epoch_ms,
                e,
            )
            raise
        # Record child workflow ID in the "local" (parent DBOS context)
        with bind_shard_keys({workflow_id: options.get("shard_key")}):
            sys_db.record_operation_result(
                {
                    "workflow_uuid": parent.workflow_id,
                    "function_id": parent.function_id,
                    "function_name": _ENQUEUE_STEP,
                    "started_at_epoch_ms": started_at_epoch_ms,
                    "output": None,
                    "error": None,
                    "serialization": None,
                    "child_workflow_id": workflow_id,
                }
            )
        return workflow_id

    def _enqueue_with_connection(
        self,
        conn_or_session: Union[sa.Connection, Session],
        options: EnqueueOptions,
        *args: Any,
        **kwargs: Any,
    ) -> str:
        if options.get("duplication_policy") == "return-existing":
            # Attaching means retrying the insert, which cannot be done inside a
            # transaction the caller owns: the collision aborts it.
            raise DBOSException(
                "duplication_policy 'return-existing' is not supported by "
                "enqueue_in_transaction. Use enqueue instead."
            )
        workflow_id, status = self._build_enqueue_status(options, *args, **kwargs)
        self._sys_db.init_workflow_with_connection(
            status,
            conn_or_session,
            creator_xid=generate_uuid(),
            reuse_policy=options.get("workflow_id_reuse_policy"),
        )
        return workflow_id

    def _enqueue_debounced(
        self,
        options: EnqueueOptions,
        debounce_deadline_epoch_ms: Optional[int],
        *args: Any,
        **kwargs: Any,
    ) -> str:
        """Internal: enqueue a debounced workflow for DebouncerClient.

        The debounce fields are not part of the public EnqueueOptions API, so
        they are stamped onto the built status here rather than passed in options.
        """
        workflow_id, status = self._build_enqueue_status(options, *args, **kwargs)
        status["debounce_deadline_epoch_ms"] = debounce_deadline_epoch_ms
        status["is_debounced"] = True
        self._sys_db.init_workflow(
            status,
            creator_xid=None,
        )
        return workflow_id

    def enqueue(
        self, options: EnqueueOptions, *args: Any, **kwargs: Any
    ) -> "WorkflowHandle[R]":
        ctx = _client_step_context("enqueue")
        check_async("DBOSClient.enqueue", warn=True)
        if ctx is not None and options.get("workflow_id") is None:
            options = {
                **options,
                "workflow_id": _client_child_workflow_id(ctx, options.get("shard_key")),
            }
        workflow_id = self._enqueue_step(ctx, options, args, kwargs)
        if self._conductor is not None:
            handle: "WorkflowHandle[R]" = self._conductor.workflow_handle(
                workflow_id, shard_key=options.get("shard_key"), is_async=False
            )
            return handle
        return WorkflowHandleClientPolling[R](
            workflow_id, self._sys_db, shard_key=options.get("shard_key")
        )

    async def enqueue_async(
        self, options: EnqueueOptions, *args: Any, **kwargs: Any
    ) -> "WorkflowHandleAsync[R]":
        ctx = _client_step_context(None)
        if ctx is not None and options.get("workflow_id") is None:
            options = {
                **options,
                "workflow_id": _client_child_workflow_id(ctx, options.get("shard_key")),
            }
        workflow_id = await asyncio.to_thread(
            self._enqueue_step, ctx, options, args, kwargs
        )
        if self._conductor is not None:
            handle: "WorkflowHandleAsync[R]" = self._conductor.workflow_handle(
                workflow_id, shard_key=options.get("shard_key"), is_async=True
            )
            return handle
        return WorkflowHandleClientAsyncPolling[R](
            workflow_id, self._sys_db, shard_key=options.get("shard_key")
        )

    def enqueue_in_transaction(
        self,
        conn_or_session: Union[sa.Connection, Session],
        options: EnqueueOptions,
        *args: Any,
        **kwargs: Any,
    ) -> "WorkflowHandle[R]":
        """
        Enqueue a workflow within a caller-owned synchronous SQLAlchemy transaction.

        The caller must commit or roll back the transaction. The returned handle
        is not valid until the transaction commits. ``conn_or_session`` must
        target the DBOS system database.

        From an async context, bridge to this synchronous method with
        ``await async_conn.run_sync(lambda sync_conn: client.enqueue_in_transaction(sync_conn, options, *args))``.

        Must not be called from a workflow body; call it from a step.
        """
        refuse_in_workflow_body("DBOSClient.enqueue_in_transaction")
        workflow_id = self._enqueue_with_connection(
            conn_or_session, options, *args, **kwargs
        )
        return WorkflowHandleClientPolling[R](
            workflow_id, self._sys_db, shard_key=options.get("shard_key")
        )

    @_client_queue_step("DBOSClient.registerQueue")
    def register_queue(
        self,
        name: str,
        *,
        global_concurrency: Optional[int] = None,
        partition_concurrency: Optional[int] = None,
        partition_worker_concurrency: Optional[int] = None,
        partition_limiter: Optional[QueueRateLimit] = None,
        limiter: Optional[QueueRateLimit] = None,
        worker_concurrency: Optional[int] = None,
        polling_interval_sec: float = 1.0,
        on_conflict: QueueConflictResolution = "always_update",
        application_name: Optional[str] = None,
        # Deprecated, retained for backwards compatibility
        concurrency: Optional[int] = None,
    ) -> Queue:
        """Register a queue from a client and persist it to the system database.

        :param name: Unique name of the queue. Used as the lookup key in the
            ``queues`` table and on every ``enqueue`` call.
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
        :param worker_concurrency: Maximum number of workflows from this queue
            that may be running on a single executor at once. ``None`` means no
            per-executor limit. May be combined with ``global_concurrency``.
        :param polling_interval_sec: How often (in seconds) the worker thread
            wakes up to look for runnable workflows on this queue. Smaller
            values reduce dequeue latency at the cost of more database load.
        :param on_conflict: Behavior when a queue with the same name already
            exists in the database. Defaults to ``"always_update"``.
            ``"update_if_latest_version"`` is rejected because clients are not
            associated with an application version. ``"never_update"`` leaves
            the existing row unchanged.
        :param application_name: The application that owns this queue and polls
            it. Defaults to the client's own application. Registering a queue
            already owned by a different application raises.
        :param concurrency: Deprecated. Use ``global_concurrency``.

        :returns: A :class:`Queue` bound to this client's system database.
        """
        check_async("DBOSClient.register_queue", warn=True)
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
        if on_conflict == "always_update":
            update_existing = True
        elif on_conflict == "never_update":
            update_existing = False
        else:
            raise DBOSException(
                "DBOSClient.register_queue does not support "
                "on_conflict='update_if_latest_version' because clients are "
                "not associated with an application version. Use "
                "'always_update' or 'never_update'."
            )

        inserted = self._sys_db.upsert_queue(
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
            application_name=application_name,
        )
        queue = self._sys_db.get_queue(name, client_system_database=self._sys_db)
        assert queue is not None, f"Queue {name} missing from database after upsert"
        if inserted:
            log_queue(queue)
        return queue

    @_client_queue_step("DBOSClient.registerQueue")
    async def register_queue_async(
        self,
        name: str,
        *,
        global_concurrency: Optional[int] = None,
        partition_concurrency: Optional[int] = None,
        partition_worker_concurrency: Optional[int] = None,
        partition_limiter: Optional[QueueRateLimit] = None,
        limiter: Optional[QueueRateLimit] = None,
        worker_concurrency: Optional[int] = None,
        polling_interval_sec: float = 1.0,
        on_conflict: QueueConflictResolution = "always_update",
        application_name: Optional[str] = None,
        # Deprecated, retained for backwards compatibility
        concurrency: Optional[int] = None,
    ) -> Queue:
        """Async version of :meth:`register_queue`."""
        return await asyncio.to_thread(
            lambda: self.register_queue(
                name,
                global_concurrency=global_concurrency,
                partition_concurrency=partition_concurrency,
                partition_worker_concurrency=partition_worker_concurrency,
                partition_limiter=partition_limiter,
                limiter=limiter,
                worker_concurrency=worker_concurrency,
                polling_interval_sec=polling_interval_sec,
                on_conflict=on_conflict,
                application_name=application_name,
                concurrency=concurrency,
            )
        )

    def retrieve_queue(self, name: str) -> Optional[Queue]:
        """Retrieve a queue by name from the client."""
        check_async("DBOSClient.retrieve_queue", warn=True)
        return self._sys_db.get_queue(name, client_system_database=self._sys_db)

    async def retrieve_queue_async(self, name: str) -> Optional[Queue]:
        """Async version of :meth:`retrieve_queue`."""
        return await asyncio.to_thread(self.retrieve_queue, name)

    @_client_step("DBOSClient.deleteQueue")
    def delete_queue(self, name: str) -> None:
        """Delete a queue. Pending workflows on it are unrecoverable."""
        check_async("DBOSClient.delete_queue", warn=True)
        self._sys_db.delete_queue(name)

    @_client_step("DBOSClient.deleteQueue")
    async def delete_queue_async(self, name: str) -> None:
        """Async version of :meth:`delete_queue`."""
        await asyncio.to_thread(self.delete_queue, name)

    @_client_queue_step("DBOSClient.listQueues", many=True)
    def list_queues(
        self, *, application_name: Optional[Union[str, List[str]]] = None
    ) -> List[Queue]:
        """List all queues registered in the system database.

        :param application_name: List only queues owned by these applications.
            By default, only list this application's queues.
        """
        check_async("DBOSClient.list_queues", warn=True)
        return self._sys_db.list_queues(
            application_name=application_name, client_system_database=self._sys_db
        )

    @_client_queue_step("DBOSClient.listQueues", many=True)
    async def list_queues_async(
        self, *, application_name: Optional[Union[str, List[str]]] = None
    ) -> List[Queue]:
        """Async version of :meth:`list_queues`."""
        return await asyncio.to_thread(
            lambda: self.list_queues(application_name=application_name)
        )

    @_client_handle_step("DBOSClient.retrieveWorkflow")
    def retrieve_workflow(
        self,
        workflow_id: str,
        *,
        existing_workflow: bool = True,
        shard_key: Optional[str] = None,
    ) -> "WorkflowHandle[R]":
        check_async("DBOSClient.retrieve_workflow", warn=True)
        if self._conductor is not None:
            retrieve = (
                self._conductor.retrieve_workflow
                if existing_workflow
                else self._conductor.workflow_handle
            )
            handle: "WorkflowHandle[R]" = retrieve(
                workflow_id, shard_key=shard_key, is_async=False
            )
            return handle
        with bind_shard_keys({workflow_id: shard_key}):
            if existing_workflow and get_workflow(self._sys_db, workflow_id) is None:
                raise DBOSNonExistentWorkflowError("target", workflow_id)
            return WorkflowHandleClientPolling[R](
                workflow_id, self._sys_db, shard_key=shard_key
            )

    @_client_handle_step("DBOSClient.retrieveWorkflow")
    async def retrieve_workflow_async(
        self,
        workflow_id: str,
        *,
        existing_workflow: bool = True,
        shard_key: Optional[str] = None,
    ) -> "WorkflowHandleAsync[R]":
        if self._conductor is not None:
            handle: "WorkflowHandleAsync[R]" = await asyncio.to_thread(
                (
                    self._conductor.retrieve_workflow
                    if existing_workflow
                    else self._conductor.workflow_handle
                ),
                workflow_id,
                shard_key=shard_key,
                is_async=True,
            )
            return handle
        with bind_shard_keys({workflow_id: shard_key}):
            if existing_workflow:
                status = await asyncio.to_thread(
                    get_workflow, self._sys_db, workflow_id
                )
                if status is None:
                    raise DBOSNonExistentWorkflowError("target", workflow_id)
            return WorkflowHandleClientAsyncPolling[R](
                workflow_id, self._sys_db, shard_key=shard_key
            )

    def wait_first(
        self,
        handles: List["WorkflowHandle[Any]"],
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
    ) -> "WorkflowHandle[Any]":
        """Wait for any one of the given workflow handles to complete and return it."""
        if not handles:
            raise ValueError("handles must not be empty")
        workflow_ids = [h.workflow_id for h in handles]
        if len(set(workflow_ids)) != len(workflow_ids):
            raise ValueError("handles must not contain duplicate workflow IDs")
        handle_map: Dict[str, "WorkflowHandle[Any]"] = {
            h.workflow_id: h for h in handles
        }

        def wait() -> str:
            if self._conductor is not None:
                return self._conductor.await_first_workflow_id(
                    workflow_ids,
                    polling_interval_sec,
                    shard_keys={h.workflow_id: h.shard_key for h in handles},
                )
            with bind_shard_keys({h.workflow_id: h.shard_key for h in handles}):
                return self._sys_db.await_first_workflow_id(
                    workflow_ids, polling_interval_sec
                )

        ctx = _client_step_context("wait_first")
        check_async("DBOSClient.wait_first", warn=True)
        return handle_map[_run_client_step(ctx, "DBOSClient.waitFirst", wait)]

    async def wait_first_async(
        self,
        handles: List["WorkflowHandleAsync[Any]"],
        *,
        polling_interval_sec: float = DEFAULT_POLLING_INTERVAL,
    ) -> "WorkflowHandleAsync[Any]":
        """Async version of :meth:`wait_first`."""
        if not handles:
            raise ValueError("handles must not be empty")
        workflow_ids = [h.workflow_id for h in handles]
        if len(set(workflow_ids)) != len(workflow_ids):
            raise ValueError("handles must not contain duplicate workflow IDs")
        handle_map: Dict[str, "WorkflowHandleAsync[Any]"] = {
            h.workflow_id: h for h in handles
        }

        async def wait() -> str:
            if self._conductor is not None:
                return await self._conductor.await_first_workflow_id_async(
                    workflow_ids,
                    polling_interval_sec,
                    shard_keys={h.workflow_id: h.shard_key for h in handles},
                )
            with bind_shard_keys({h.workflow_id: h.shard_key for h in handles}):
                return await self._sys_db.await_first_workflow_id_async(
                    workflow_ids, polling_interval_sec
                )

        ctx = _client_step_context(None)
        completed_id = await _run_client_step_async(ctx, "DBOSClient.waitFirst", wait)
        return handle_map[completed_id]

    def _external_storage(self) -> ExternalStorage:
        if self._conductor is not None:
            raise DBOSException(
                "This operation is not supported by a DBOSClient created with a conductor_key."
            )
        if self._external_storage_field is None:
            raise DBOSExternalStoreNotConfiguredError(None, [])
        return self._external_storage_field

    @_client_step("DBOSClient.storeExternalObject")
    def store_external_object(
        self,
        value: T,
        *,
        owner_workflow_id: str,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        key: Optional[str] = None,
        shard_key: Optional[str] = None,
        store_id: Optional[str] = None,
    ) -> ExternalObjectRef[T]:
        """Upload a value to an external store (if there are multiple, specify one with store_id) and return a ref to it. A bytes value is stored as is, without serialization, which is fastest for large objects."""
        check_async("DBOSClient.store_external_object", warn=True)
        with bind_shard_keys({owner_workflow_id: shard_key}):
            return self._external_storage().store(
                value,
                owner_workflow_id=owner_workflow_id,
                serialization_type=serialization_type,
                key=key,
                store_id=store_id,
            )

    @_client_step("DBOSClient.storeExternalObject")
    async def store_external_object_async(
        self,
        value: T,
        *,
        owner_workflow_id: str,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        key: Optional[str] = None,
        shard_key: Optional[str] = None,
        store_id: Optional[str] = None,
    ) -> ExternalObjectRef[T]:
        """Upload a value to an external store (if there are multiple, specify one with store_id) and return a ref to it. A bytes value is stored as is, without serialization, which is fastest for large objects."""
        with bind_shard_keys({owner_workflow_id: shard_key}):
            return await self._external_storage().store_async(
                value,
                owner_workflow_id=owner_workflow_id,
                serialization_type=serialization_type,
                key=key,
                store_id=store_id,
            )

    def load_external_object(self, ref: ExternalObjectRef[T]) -> T:
        """Load the value an external object ref points to. Call it from a step, not a workflow, and use the value in that step: a step's return value is checkpointed, so return only a small result."""
        check_async("DBOSClient.load_external_object", warn=True)
        refuse_in_workflow_body("DBOSClient.load_external_object")
        return cast(T, self._external_storage().get(ref))

    async def load_external_object_async(self, ref: ExternalObjectRef[T]) -> T:
        """Load the value an external object ref points to. Call it from a step, not a workflow, and use the value in that step: a step's return value is checkpointed, so return only a small result."""
        refuse_in_workflow_body("DBOSClient.load_external_object_async")
        return cast(T, await self._external_storage().get_async(ref))

    def _send_messages(
        self,
        messages: List[SendMessage],
        serialization_type: Optional[WorkflowSerializationFormat],
        send_to_forks: bool,
        function_name: str,
    ) -> None:
        if self._conductor is not None:
            return self._conductor.send_bulk(
                messages,
                serialization_type=serialization_type,
                send_to_forks=send_to_forks,
            )
        self._sys_db.send_bulk(
            messages,
            serialization_type=serialization_type,
            workflow_id=None,
            function_id=None,
            function_name=function_name,
            send_to_forks=send_to_forks,
        )

    def send(
        self,
        destination_id: str,
        message: Any,
        topic: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        *,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        send_to_forks: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        ctx = _client_step_context("send")
        check_async("DBOSClient.send", warn=True)
        messages = _with_send_keys(
            ctx,
            [SendMessage(destination_id, message, topic, idempotency_key, shard_key)],
        )
        _run_client_step(
            ctx,
            "DBOSClient.send",
            lambda: self._send_messages(
                messages, serialization_type, send_to_forks, "DBOS.send"
            ),
        )

    async def send_async(
        self,
        destination_id: str,
        message: Any,
        topic: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        *,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        send_to_forks: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        ctx = _client_step_context(None)
        messages = _with_send_keys(
            ctx,
            [SendMessage(destination_id, message, topic, idempotency_key, shard_key)],
        )
        await _run_client_step_async(
            ctx,
            "DBOSClient.send",
            lambda: asyncio.to_thread(
                self._send_messages,
                messages,
                serialization_type,
                send_to_forks,
                "DBOS.send",
            ),
        )

    def send_in_transaction(
        self,
        conn_or_session: Union[sa.Connection, Session],
        destination_id: str,
        message: Any,
        topic: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        *,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        send_to_forks: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """
        Send a message to a workflow within a caller-owned synchronous SQLAlchemy transaction.

        The caller must commit or roll back the transaction. The message is not
        visible to the destination workflow until the transaction commits.
        ``conn_or_session`` must target the DBOS system database.

        From an async context, bridge to this synchronous method with
        ``await async_conn.run_sync(lambda sync_conn: client.send_in_transaction(sync_conn, destination_id, message))``.

        Must not be called from a workflow body; call it from a step.
        """
        refuse_in_workflow_body("DBOSClient.send_in_transaction")
        self._sys_db.send_bulk_with_connection(
            [SendMessage(destination_id, message, topic, idempotency_key, shard_key)],
            conn_or_session,
            serialization_type=serialization_type,
            function_name="DBOS.send",
            send_to_forks=send_to_forks,
        )

    def send_bulk(
        self,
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
        ctx = _client_step_context("send_bulk")
        check_async("DBOSClient.send_bulk", warn=True)
        keyed = _with_send_keys(ctx, messages)
        _run_client_step(
            ctx,
            "DBOSClient.sendBulk",
            lambda: self._send_messages(
                keyed, serialization_type, send_to_forks, "DBOS.send_bulk"
            ),
        )

    async def send_bulk_async(
        self,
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
        ctx = _client_step_context(None)
        keyed = _with_send_keys(ctx, messages)
        await _run_client_step_async(
            ctx,
            "DBOSClient.sendBulk",
            lambda: asyncio.to_thread(
                self._send_messages,
                keyed,
                serialization_type,
                send_to_forks,
                "DBOS.send_bulk",
            ),
        )

    def send_bulk_in_transaction(
        self,
        conn_or_session: Union[sa.Connection, Session],
        messages: List[SendMessage],
        *,
        serialization_type: Optional[
            WorkflowSerializationFormat
        ] = WorkflowSerializationFormat.DEFAULT,
        send_to_forks: bool = False,
    ) -> None:
        """
        Send many messages to workflow executions within a caller-owned synchronous SQLAlchemy transaction.

        The caller must commit or roll back the transaction. The messages are
        not visible to their destination workflows until the transaction
        commits. ``conn_or_session`` must target the DBOS system database.

        If `send_to_forks` is set, every message is also delivered to all
        workflows recursively forked from its destination.

        Must not be called from a workflow body; call it from a step.
        """
        refuse_in_workflow_body("DBOSClient.send_bulk_in_transaction")
        self._sys_db.send_bulk_with_connection(
            messages,
            conn_or_session,
            serialization_type=serialization_type,
            function_name="DBOS.send_bulk",
            send_to_forks=send_to_forks,
        )

    @_client_step("DBOSClient.getEvent")
    def get_event(
        self,
        workflow_id: str,
        key: str,
        timeout_seconds: float = 60,
        *,
        shard_key: Optional[str] = None,
    ) -> Any:
        check_async("DBOSClient.get_event", warn=True)
        if self._conductor is not None:
            return self._conductor.get_event(
                workflow_id, key, timeout_seconds, shard_key=shard_key
            )
        with bind_shard_keys({workflow_id: shard_key}):
            return self._sys_db.get_event(workflow_id, key, timeout_seconds)

    @_client_step("DBOSClient.getEvent")
    async def get_event_async(
        self,
        workflow_id: str,
        key: str,
        timeout_seconds: float = 60,
        *,
        shard_key: Optional[str] = None,
    ) -> Any:
        if self._conductor is not None:
            return await self._conductor.get_event_async(
                workflow_id, key, timeout_seconds, shard_key=shard_key
            )
        with bind_shard_keys({workflow_id: shard_key}):
            return await self._sys_db.get_event_async(workflow_id, key, timeout_seconds)

    @_client_step("DBOSClient.cancelWorkflow")
    def cancel_workflow(
        self,
        workflow_id: str,
        *,
        cancel_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        check_async("DBOSClient.cancel_workflow", warn=True)
        if self._conductor is not None:
            return self._conductor.cancel_workflows(
                [workflow_id], cancel_children=cancel_children, shard_key=shard_key
            )
        with bind_shard_keys({workflow_id: shard_key}):
            self._sys_db.cancel_workflows(
                [workflow_id], cancel_children=cancel_children
            )

    @_client_step("DBOSClient.cancelWorkflow")
    async def cancel_workflow_async(
        self,
        workflow_id: str,
        *,
        cancel_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        with bind_shard_keys({workflow_id: shard_key}):
            await asyncio.to_thread(
                self.cancel_workflow,
                workflow_id,
                cancel_children=cancel_children,
                shard_key=shard_key,
            )

    @_client_step("DBOSClient.cancelWorkflows")
    def cancel_workflows(
        self,
        workflow_ids: List[str],
        *,
        cancel_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        check_async("DBOSClient.cancel_workflows", warn=True)
        if self._conductor is not None:
            return self._conductor.cancel_workflows(
                workflow_ids, cancel_children=cancel_children, shard_key=shard_key
            )
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            self._sys_db.cancel_workflows(workflow_ids, cancel_children=cancel_children)

    @_client_step("DBOSClient.cancelWorkflows")
    async def cancel_workflows_async(
        self,
        workflow_ids: List[str],
        *,
        cancel_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            await asyncio.to_thread(
                self.cancel_workflows,
                workflow_ids,
                cancel_children=cancel_children,
                shard_key=shard_key,
            )

    @_client_step("DBOSClient.updateWorkflowAttributes")
    def update_workflow_attributes(
        self,
        workflow_id: str,
        attributes: Optional[Dict[str, Any]],
        *,
        merge: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Replace the custom attributes attached to a workflow by ID. Pass None to clear all attributes.
        With merge=True, atomically merge top-level keys instead (requires a dict).
        Raises DBOSNonExistentWorkflowError if the workflow does not exist."""
        check_async("DBOSClient.update_workflow_attributes", warn=True)
        if self._conductor is not None:
            return self._conductor.update_workflow_attributes(
                workflow_id, attributes, merge=merge, shard_key=shard_key
            )
        with bind_shard_keys({workflow_id: shard_key}):
            self._sys_db.update_workflow_attributes(
                workflow_id, attributes, merge=merge
            )

    @_client_step("DBOSClient.updateWorkflowAttributes")
    async def update_workflow_attributes_async(
        self,
        workflow_id: str,
        attributes: Optional[Dict[str, Any]],
        *,
        merge: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        """Replace the custom attributes attached to a workflow by ID. Pass None to clear all attributes.
        With merge=True, atomically merge top-level keys instead (requires a dict).
        Raises DBOSNonExistentWorkflowError if the workflow does not exist."""
        with bind_shard_keys({workflow_id: shard_key}):
            await asyncio.to_thread(
                self.update_workflow_attributes,
                workflow_id,
                attributes,
                merge=merge,
                shard_key=shard_key,
            )

    @_client_step("DBOSClient.deleteWorkflow")
    def delete_workflow(
        self,
        workflow_id: str,
        *,
        delete_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        # delete_workflows makes the check_async call.
        with bind_shard_keys({workflow_id: shard_key}):
            self.delete_workflows(
                [workflow_id], delete_children=delete_children, shard_key=shard_key
            )

    @_client_step("DBOSClient.deleteWorkflow")
    async def delete_workflow_async(
        self,
        workflow_id: str,
        *,
        delete_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        with bind_shard_keys({workflow_id: shard_key}):
            await asyncio.to_thread(
                self.delete_workflows,
                [workflow_id],
                delete_children=delete_children,
                shard_key=shard_key,
            )

    @_client_step("DBOSClient.deleteWorkflows")
    def delete_workflows(
        self,
        workflow_ids: List[str],
        *,
        delete_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        check_async("DBOSClient.delete_workflows", warn=True)
        if self._conductor is not None:
            return self._conductor.delete_workflows(
                workflow_ids, delete_children=delete_children, shard_key=shard_key
            )
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            self._sys_db.delete_workflows(workflow_ids, delete_children=delete_children)

    @_client_step("DBOSClient.deleteWorkflows")
    async def delete_workflows_async(
        self,
        workflow_ids: List[str],
        *,
        delete_children: bool = False,
        shard_key: Optional[str] = None,
    ) -> None:
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            await asyncio.to_thread(
                self.delete_workflows,
                workflow_ids,
                delete_children=delete_children,
                shard_key=shard_key,
            )

    @_client_handle_step("DBOSClient.resumeWorkflow")
    def resume_workflow(
        self,
        workflow_id: str,
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> "WorkflowHandle[Any]":
        check_async("DBOSClient.resume_workflow", warn=True)
        if self._conductor is not None:
            self._conductor.resume_workflows(
                [workflow_id],
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
                shard_key=shard_key,
            )
            handle: "WorkflowHandle[Any]" = self._conductor.workflow_handle(
                workflow_id, shard_key=shard_key, is_async=False
            )
            return handle
        with bind_shard_keys({workflow_id: shard_key}):
            self._sys_db.resume_workflows(
                [workflow_id],
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
            )
            return WorkflowHandleClientPolling[Any](
                workflow_id, self._sys_db, shard_key=shard_key
            )

    @_client_handle_step("DBOSClient.resumeWorkflow")
    async def resume_workflow_async(
        self,
        workflow_id: str,
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> "WorkflowHandleAsync[Any]":
        if self._conductor is not None:
            await asyncio.to_thread(
                self._conductor.resume_workflows,
                [workflow_id],
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
                shard_key=shard_key,
            )
            handle: "WorkflowHandleAsync[Any]" = self._conductor.workflow_handle(
                workflow_id, shard_key=shard_key, is_async=True
            )
            return handle
        with bind_shard_keys({workflow_id: shard_key}):
            await asyncio.to_thread(
                self.resume_workflow,
                workflow_id,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
            )
            return WorkflowHandleClientAsyncPolling[Any](
                workflow_id, self._sys_db, shard_key=shard_key
            )

    @_client_handle_step("DBOSClient.resumeWorkflows", many=True)
    def resume_workflows(
        self,
        workflow_ids: List[str],
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> "List[WorkflowHandle[Any]]":
        check_async("DBOSClient.resume_workflows", warn=True)
        if self._conductor is not None:
            self._conductor.resume_workflows(
                workflow_ids,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
                shard_key=shard_key,
            )
            return [
                self._conductor.workflow_handle(
                    wfid, shard_key=shard_key, is_async=False
                )
                for wfid in workflow_ids
            ]
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            self._sys_db.resume_workflows(
                workflow_ids,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
            )
            return [
                WorkflowHandleClientPolling[Any](
                    wfid, self._sys_db, shard_key=shard_key
                )
                for wfid in workflow_ids
            ]

    @_client_handle_step("DBOSClient.resumeWorkflows", many=True)
    async def resume_workflows_async(
        self,
        workflow_ids: List[str],
        *,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
    ) -> "List[WorkflowHandleAsync[Any]]":
        if self._conductor is not None:
            await asyncio.to_thread(
                self._conductor.resume_workflows,
                workflow_ids,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
                shard_key=shard_key,
            )
            return [
                self._conductor.workflow_handle(
                    wfid, shard_key=shard_key, is_async=True
                )
                for wfid in workflow_ids
            ]
        with bind_shard_keys({wid: shard_key for wid in workflow_ids}):
            await asyncio.to_thread(
                self._sys_db.resume_workflows,
                workflow_ids,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
            )
            return [
                WorkflowHandleClientAsyncPolling[Any](
                    wfid, self._sys_db, shard_key=shard_key
                )
                for wfid in workflow_ids
            ]

    @_client_handle_step("DBOSClient.rewindWorkflow")
    def rewind_workflow(
        self,
        workflow_id: str,
        *,
        start_step: Optional[int] = None,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
        keep_messages: bool = False,
    ) -> "WorkflowHandle[Any]":
        """Rewind a workflow to a step (default: the first). Only a workflow in a
        terminal state can be rewound.

        By default, rewind deletes unread messages and messages read by discarded
        steps. Set keep_messages=True to retain unread messages and make messages
        read by discarded steps available again. A full rewind also applies this
        policy to messages read by older SDKs without a recorded step ID.
        A partial rewind leaves those messages consumed.
        Keeping messages requires a direct database connection.
        """
        check_async("DBOSClient.rewind_workflow", warn=True)
        if self._conductor is not None:
            if keep_messages:
                raise DBOSException("Conductor does not support keep_messages=True.")
            self._conductor.rewind_workflow(
                workflow_id,
                start_step,
                application_version=application_version,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
                shard_key=shard_key,
            )
            handle: "WorkflowHandle[Any]" = self._conductor.workflow_handle(
                workflow_id, shard_key=shard_key, is_async=False
            )
            return handle
        with bind_shard_keys({workflow_id: shard_key}):
            self._sys_db.rewind_workflow(
                workflow_id,
                1 if start_step is None else start_step,
                application_version=application_version,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
                keep_messages=keep_messages,
            )
            return WorkflowHandleClientPolling[Any](
                workflow_id, self._sys_db, shard_key=shard_key
            )

    @_client_handle_step("DBOSClient.rewindWorkflow")
    async def rewind_workflow_async(
        self,
        workflow_id: str,
        *,
        start_step: Optional[int] = None,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        shard_key: Optional[str] = None,
        keep_messages: bool = False,
    ) -> "WorkflowHandleAsync[Any]":
        """Rewind a workflow to a step (default: the first). Only a workflow in a
        terminal state can be rewound.

        By default, rewind deletes unread messages and messages read by discarded
        steps. Set keep_messages=True to retain unread messages and make messages
        read by discarded steps available again. A full rewind also applies this
        policy to messages read by older SDKs without a recorded step ID.
        A partial rewind leaves those messages consumed.
        Keeping messages requires a direct database connection.
        """
        if self._conductor is not None:
            if keep_messages:
                raise DBOSException("Conductor does not support keep_messages=True.")
            await asyncio.to_thread(
                self._conductor.rewind_workflow,
                workflow_id,
                start_step,
                application_version=application_version,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
                shard_key=shard_key,
            )
            handle: "WorkflowHandleAsync[Any]" = self._conductor.workflow_handle(
                workflow_id, shard_key=shard_key, is_async=True
            )
            return handle
        with bind_shard_keys({workflow_id: shard_key}):
            await asyncio.to_thread(
                self._sys_db.rewind_workflow,
                workflow_id,
                1 if start_step is None else start_step,
                application_version=application_version,
                queue_name=queue_name,
                queue_partition_key=queue_partition_key,
                keep_messages=keep_messages,
            )
            return WorkflowHandleClientAsyncPolling[Any](
                workflow_id, self._sys_db, shard_key=shard_key
            )

    @_client_step("DBOSClient.setWorkflowDelay")
    def set_workflow_delay(
        self,
        workflow_id: str,
        *,
        delay_seconds: Optional[float] = None,
        delay_until_epoch_ms: Optional[int] = None,
        shard_key: Optional[str] = None,
    ) -> None:
        check_async("DBOSClient.set_workflow_delay", warn=True)
        if self._conductor is not None:
            return self._conductor.set_workflow_delay(
                workflow_id,
                delay_seconds=delay_seconds,
                delay_until_epoch_ms=delay_until_epoch_ms,
                shard_key=shard_key,
            )
        with bind_shard_keys({workflow_id: shard_key}):
            self._sys_db.set_workflow_delay(
                workflow_id,
                delay_seconds=delay_seconds,
                delay_until_epoch_ms=delay_until_epoch_ms,
            )

    @_client_step("DBOSClient.setWorkflowDelay")
    async def set_workflow_delay_async(
        self,
        workflow_id: str,
        *,
        delay_seconds: Optional[float] = None,
        delay_until_epoch_ms: Optional[int] = None,
        shard_key: Optional[str] = None,
    ) -> None:
        with bind_shard_keys({workflow_id: shard_key}):
            await asyncio.to_thread(
                self.set_workflow_delay,
                workflow_id,
                delay_seconds=delay_seconds,
                delay_until_epoch_ms=delay_until_epoch_ms,
                shard_key=shard_key,
            )

    @_client_step("DBOSClient.listWorkflows")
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
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        check_async("DBOSClient.list_workflows", warn=True)
        filters: Dict[str, Any] = dict(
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
        if self._conductor is not None:
            return self._conductor.list_workflows(filters)
        return self._sys_db.list_workflows(**filters)

    @_client_step("DBOSClient.listWorkflows")
    async def list_workflows_async(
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
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        return await asyncio.to_thread(
            self.list_workflows,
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

    @_client_step("DBOSClient.listQueuedWorkflows")
    def list_queued_workflows(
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
        is_fork: Optional[bool] = None,
        has_parent: Optional[bool] = None,
        attributes: Optional[Dict[str, Any]] = None,
        application_name: Optional[str | list[str]] = None,
        shard_key: Optional[str | list[str]] = None,
        parent_shard_key: Optional[str | list[str]] = None,
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        check_async("DBOSClient.list_queued_workflows", warn=True)
        filters: Dict[str, Any] = dict(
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
        if self._conductor is not None:
            return self._conductor.list_workflows(filters)
        return self._sys_db.list_workflows(**filters)

    @_client_step("DBOSClient.listQueuedWorkflows")
    async def list_queued_workflows_async(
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
        is_fork: Optional[bool] = None,
        has_parent: Optional[bool] = None,
        attributes: Optional[Dict[str, Any]] = None,
        application_name: Optional[str | list[str]] = None,
        shard_key: Optional[str | list[str]] = None,
        parent_shard_key: Optional[str | list[str]] = None,
        object_name: Optional[str | list[str]] = None,
        object_id: Optional[str | list[str]] = None,
    ) -> List[WorkflowStatus]:
        return await asyncio.to_thread(
            self.list_queued_workflows,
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
            is_fork=is_fork,
            has_parent=has_parent,
            attributes=attributes,
            application_name=application_name,
            shard_key=shard_key,
            parent_shard_key=parent_shard_key,
            object_name=object_name,
            object_id=object_id,
        )

    @_client_step("DBOSClient.listWorkflowSteps")
    def list_workflow_steps(
        self,
        workflow_id: str,
        *,
        load_output: bool = True,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        shard_key: Optional[str] = None,
    ) -> List[StepInfo]:
        check_async("DBOSClient.list_workflow_steps", warn=True)
        if self._conductor is not None:
            return self._conductor.list_workflow_steps(
                workflow_id,
                load_output=load_output,
                limit=limit,
                offset=offset,
                shard_key=shard_key,
            )
        with bind_shard_keys({workflow_id: shard_key}):
            return self._sys_db.list_workflow_steps(
                workflow_id, load_output=load_output, limit=limit, offset=offset
            )

    @_client_step("DBOSClient.listWorkflowSteps")
    async def list_workflow_steps_async(
        self,
        workflow_id: str,
        *,
        load_output: bool = True,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        shard_key: Optional[str] = None,
    ) -> List[StepInfo]:
        with bind_shard_keys({workflow_id: shard_key}):
            return await asyncio.to_thread(
                self.list_workflow_steps,
                workflow_id,
                load_output=load_output,
                limit=limit,
                offset=offset,
                shard_key=shard_key,
            )

    def fork_workflow(
        self,
        workflow_id: str,
        start_step: int,
        *,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        replacement_children: Optional[dict[str, str]] = None,
        timeout_seconds: Optional[float] = None,
        shard_key: Optional[str] = None,
    ) -> "WorkflowHandle[Any]":
        ctx = _client_step_context("fork_workflow")
        check_async("DBOSClient.fork_workflow", warn=True)
        # Taken before the step, so a replay consumes the SetWorkflowID block's ID as the first run did.
        assigned_id = take_fork_workflow_id()
        with bind_shard_keys({workflow_id: shard_key}):

            def fork() -> str:
                if self._conductor is not None:
                    return self._conductor.fork_workflow(
                        workflow_id,
                        start_step,
                        application_version=application_version,
                        queue_name=queue_name,
                        queue_partition_key=queue_partition_key,
                        replacement_children=replacement_children,
                        timeout_seconds=timeout_seconds,
                        forked_workflow_id=assigned_id,
                        shard_key=shard_key,
                    )
                return fork_workflow(
                    self._sys_db,
                    workflow_id,
                    start_step,
                    application_version=application_version,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    replacement_children=replacement_children,
                    timeout_seconds=timeout_seconds,
                    forked_workflow_id=assigned_id,
                )

            forked_workflow_id = _run_client_step(ctx, "DBOSClient.forkWorkflow", fork)
            if self._conductor is not None:
                handle: "WorkflowHandle[Any]" = self._conductor.workflow_handle(
                    forked_workflow_id, shard_key=shard_key, is_async=False
                )
                return handle
            # A fork lives under its original's shard key, however the caller supplied it.
            return WorkflowHandleClientPolling[Any](
                forked_workflow_id,
                self._sys_db,
                shard_key=self._sys_db._key_hint(workflow_id),
            )

    async def fork_workflow_async(
        self,
        workflow_id: str,
        start_step: int,
        *,
        application_version: Optional[str] = None,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
        replacement_children: Optional[dict[str, str]] = None,
        timeout_seconds: Optional[float] = None,
        shard_key: Optional[str] = None,
    ) -> "WorkflowHandleAsync[Any]":
        ctx = _client_step_context(None)
        # Taken before the step, so a replay consumes the SetWorkflowID block's ID as the first run did.
        assigned_id = take_fork_workflow_id()
        with bind_shard_keys({workflow_id: shard_key}):

            async def fork() -> str:
                if self._conductor is not None:
                    return await asyncio.to_thread(
                        self._conductor.fork_workflow,
                        workflow_id,
                        start_step,
                        application_version=application_version,
                        queue_name=queue_name,
                        queue_partition_key=queue_partition_key,
                        replacement_children=replacement_children,
                        timeout_seconds=timeout_seconds,
                        forked_workflow_id=assigned_id,
                        shard_key=shard_key,
                    )
                return await asyncio.to_thread(
                    fork_workflow,
                    self._sys_db,
                    workflow_id,
                    start_step,
                    application_version=application_version,
                    queue_name=queue_name,
                    queue_partition_key=queue_partition_key,
                    replacement_children=replacement_children,
                    timeout_seconds=timeout_seconds,
                    forked_workflow_id=assigned_id,
                )

            forked_workflow_id = await _run_client_step_async(
                ctx, "DBOSClient.forkWorkflow", fork
            )
            if self._conductor is not None:
                handle: "WorkflowHandleAsync[Any]" = self._conductor.workflow_handle(
                    forked_workflow_id, shard_key=shard_key, is_async=True
                )
                return handle
            # A fork lives under its original's shard key, however the caller supplied it.
            return WorkflowHandleClientAsyncPolling[Any](
                forked_workflow_id,
                self._sys_db,
                shard_key=self._sys_db._key_hint(workflow_id),
            )

    def import_archived_workflow(
        self, workflow_id: str, completed_at: int
    ) -> "WorkflowHandle[Any]":
        """Copy one archived snapshot of a workflow back into the system database.

        Args:
            workflow_id: The workflow's ID. It must not already be in the system database.
            completed_at: The snapshot to import, as its WorkflowStatus.completed_at (Unix epoch ms). The imported workflow's completed_at is the import time, so retention keeps it for its usual period from now.

        Returns:
            A handle to the imported workflow.

        Raises:
            DBOSWorkflowArchiveNotConfiguredError: If this client has no workflow_archive.
            DBOSNonExistentWorkflowError: If the archive has no such snapshot.
            DBOSWorkflowIDInUseError: If the workflow ID is already in the system database.
        """
        ctx = _client_step_context("import_archived_workflow")
        check_async("DBOSClient.import_archived_workflow", warn=True)

        def restore() -> None:
            import_archived_workflow(
                self._sys_db, self._workflow_archive, workflow_id, completed_at
            )

        _run_client_step(ctx, "DBOSClient.importArchivedWorkflow", restore)
        return WorkflowHandleClientPolling[Any](workflow_id, self._sys_db)

    async def import_archived_workflow_async(
        self, workflow_id: str, completed_at: int
    ) -> "WorkflowHandleAsync[Any]":
        """Copy one archived snapshot of a workflow back into the system database.

        Args:
            workflow_id: The workflow's ID. It must not already be in the system database.
            completed_at: The snapshot to import, as its WorkflowStatus.completed_at (Unix epoch ms). The imported workflow's completed_at is the import time, so retention keeps it for its usual period from now.

        Returns:
            A handle to the imported workflow.

        Raises:
            DBOSWorkflowArchiveNotConfiguredError: If this client has no workflow_archive.
            DBOSNonExistentWorkflowError: If the archive has no such snapshot.
            DBOSWorkflowIDInUseError: If the workflow ID is already in the system database.
        """
        ctx = _client_step_context(None)

        async def restore() -> None:
            await asyncio.to_thread(
                import_archived_workflow,
                self._sys_db,
                self._workflow_archive,
                workflow_id,
                completed_at,
            )

        await _run_client_step_async(ctx, "DBOSClient.importArchivedWorkflow", restore)
        return WorkflowHandleClientAsyncPolling[Any](workflow_id, self._sys_db)

    def read_stream(
        self,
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
            workflow_id: The ID of the workflow that wrote to the stream
            key: The stream key to read from
            offset: The offset to start reading from (defaults to 0, the start of the stream)
            polling_interval_sec: Polling interval in seconds when waiting for new values when not using LISTEN/NOTIFY.
                Must be at least 0.001. Defaults to the configured notification_listener_polling_interval_sec (1.0 if not configured).
            timeout_seconds: How long to wait for each value before raising DBOSStreamTimeoutError.

        Yields:
            The values written to the stream in order
        """
        ctx = get_local_dbos_context()
        if ctx is not None and ctx.is_workflow():
            # An async workflow's body runs on the event loop every other coroutine shares.
            check_async("read_stream")
        else:
            check_async("DBOSClient.read_stream", warn=True)
        yield from read_stream(
            self._sys_db,
            workflow_id,
            key,
            offset=offset,
            polling_interval=polling_interval_sec,
            timeout_seconds=timeout_seconds,
            shard_key=shard_key,
            function_name=_READ_STREAM_STEP,
        )

    async def read_stream_async(
        self,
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
            workflow_id: The ID of the workflow that wrote to the stream
            key: The stream key to read from
            offset: The offset to start reading from (defaults to 0, the start of the stream)
            polling_interval_sec: Polling interval in seconds when waiting for new values when not using LISTEN/NOTIFY.
                Must be at least 0.001. Defaults to the configured notification_listener_polling_interval_sec (1.0 if not configured).
            timeout_seconds: How long to wait for each value before raising DBOSStreamTimeoutError.

        Yields:
            The values written to the stream in order
        """
        values = read_stream_async(
            self._sys_db,
            workflow_id,
            key,
            offset=offset,
            polling_interval=polling_interval_sec,
            timeout_seconds=timeout_seconds,
            shard_key=shard_key,
            function_name=_READ_STREAM_STEP,
        )
        try:
            async for value in values:
                yield value
        finally:
            # Close rather than abandon, so the listener is unregistered here and not at collection.
            await values.aclose()

    @_client_step("DBOSClient.readStreamOffset")
    def read_stream_offset(
        self,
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
            workflow_id: The ID of the workflow that wrote to the stream
            key: The stream key to read from
            offset: The offset to read
            polling_interval_sec: Polling interval in seconds when waiting for the value when not using LISTEN/NOTIFY.
                Must be at least 0.001. Defaults to the configured notification_listener_polling_interval_sec (1.0 if not configured).
            timeout_seconds: How long to wait for the value before raising DBOSStreamTimeoutError.
                Defaults to None, waiting indefinitely.

        Returns:
            The value at the offset

        Raises:
            DBOSStreamTimeoutError: If the timeout passes, or the stream ends before reaching the offset
        """
        check_async("DBOSClient.read_stream_offset", warn=True)
        return read_stream_offset(
            self._sys_db,
            workflow_id,
            key,
            offset,
            polling_interval=polling_interval_sec,
            timeout_seconds=timeout_seconds,
            shard_key=shard_key,
            checkpoint=False,
        )

    @_client_step("DBOSClient.readStreamOffset")
    async def read_stream_offset_async(
        self,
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
            workflow_id: The ID of the workflow that wrote to the stream
            key: The stream key to read from
            offset: The offset to read
            polling_interval_sec: Polling interval in seconds when waiting for the value when not using LISTEN/NOTIFY.
                Must be at least 0.001. Defaults to the configured notification_listener_polling_interval_sec (1.0 if not configured).
            timeout_seconds: How long to wait for the value before raising DBOSStreamTimeoutError.
                Defaults to None, waiting indefinitely.

        Returns:
            The value at the offset

        Raises:
            DBOSStreamTimeoutError: If the timeout passes, or the stream ends before reaching the offset
        """
        return await read_stream_offset_async(
            self._sys_db,
            workflow_id,
            key,
            offset,
            polling_interval=polling_interval_sec,
            timeout_seconds=timeout_seconds,
            shard_key=shard_key,
            checkpoint=False,
        )

    # ── Schedule API ──────────────────────────────────────────────

    @_client_step("DBOSClient.createSchedule")
    def create_schedule(
        self,
        *,
        schedule_name: str,
        workflow_name: str,
        schedule: str,
        context: Any = None,
        workflow_class_name: Optional[str] = None,
        automatic_backfill: bool = False,
        cron_timezone: Optional[str] = None,
        queue_name: Optional[str] = None,
        application_name: Optional[str] = None,
        shard_key: Optional[str] = None,
        object_name: Optional[str] = None,
        object_id: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> None:
        """
        Create a cron schedule that periodically invokes a workflow.

        Args:
            schedule_name: Unique name identifying this schedule.
            workflow_name: Fully-qualified name of the workflow function to invoke.
            schedule: A cron expression (supports seconds with 6 fields).
            context: A context object passed as the second argument to every invocation. Defaults to ``None``.
            workflow_class_name: Class name for static class method workflows. Defaults to ``None``.
            automatic_backfill: If ``True``, on startup the scheduler will automatically backfill missed executions since the last time the schedule fired. Defaults to ``False``.
            cron_timezone: IANA timezone name (e.g. ``"America/New_York"``) in which to evaluate the cron expression. Defaults to ``None`` (UTC).
            queue_name: Optional name of a queue to enqueue scheduled workflows to. If ``None``, uses the internal queue. Defaults to ``None``.
            application_name: The application that owns this schedule and runs its workflows. Defaults to the client's own application. Leaving both unset creates an unclaimed schedule, which every application sharing the system database will run.
            object_name: The durable object whose method ``workflow_name`` is; given with ``object_id``.
            object_id: The ID of the durable object the scheduled method runs on.
            queue_partition_key: Partition key to enqueue scheduled workflows under; requires ``queue_name``.

        Raises:
            DBOSException: If the cron expression is invalid, a schedule with the same name already exists, or the existing schedule belongs to another application.
        """
        check_async("DBOSClient.create_schedule", warn=True)
        if not croniter.is_valid(schedule, second_at_beginning=True):
            raise DBOSException(f"Invalid cron schedule: '{schedule}'")
        _validate_schedule_target(
            object_name, object_id, workflow_class_name, queue_name, queue_partition_key
        )
        if cron_timezone is not None:
            try:
                ZoneInfo(cron_timezone)
            except (KeyError, Exception):
                raise DBOSException(f"Invalid timezone: '{cron_timezone}'")
        sched = WorkflowSchedule(
            schedule_id=generate_uuid(),
            schedule_name=schedule_name,
            workflow_name=workflow_name,
            workflow_class_name=workflow_class_name,
            schedule=schedule,
            status="ACTIVE",
            context=self._sys_db.serializer.serialize(context),
            last_fired_at=None,
            automatic_backfill=automatic_backfill,
            cron_timezone=cron_timezone,
            queue_name=queue_name,
            application_name=(
                application_name
                if application_name is not None
                else self._sys_db.app_name
            ),
            shard_key=shard_key,
            object_name=object_name,
            object_id=object_id,
            queue_partition_key=queue_partition_key,
        )

        def create() -> None:
            with self._sys_db.engine.begin() as c:
                self._check_schedule_queue(c, sched)
                self._sys_db.create_schedule(sched, conn=c)

        _retried_in_workflow(self._sys_db, create)

    def _check_schedule_queue(self, c: sa.Connection, sched: WorkflowSchedule) -> None:
        # Only a queue in the queues table can be checked; the client cannot see in-memory queues.
        queue_name = sched["queue_name"]
        if queue_name is not None:
            queue = self._sys_db.get_queue(queue_name, conn=c)
            check_schedule_partition(queue, queue_name, sched["queue_partition_key"])

    @_client_step("DBOSClient.listSchedules")
    def list_schedules(
        self,
        *,
        status: Optional[Union[str, List[str]]] = None,
        workflow_name: Optional[Union[str, List[str]]] = None,
        schedule_name_prefix: Optional[Union[str, List[str]]] = None,
        application_name: Optional[Union[str, List[str]]] = None,
    ) -> List[WorkflowSchedule]:
        """
        Return all registered workflow schedules, optionally filtered.

        Args:
            status: Filter by status (e.g. ``"ACTIVE"``) or a list of statuses
            workflow_name: Filter by workflow name or a list of names
            schedule_name_prefix: Filter by schedule name prefix or a list of prefixes
            application_name: List only schedules owned by these applications.
                By default, only list this application's schedules.
        """
        check_async("DBOSClient.list_schedules", warn=True)
        schedules = _retried_in_workflow(
            self._sys_db,
            lambda: self._sys_db.list_schedules(
                status=status,
                workflow_name=workflow_name,
                schedule_name_prefix=schedule_name_prefix,
                application_name=application_name,
            ),
        )
        for s in schedules:
            s["context"] = safe_deserialize_schedule_context(
                self._sys_db.serializer,
                s["schedule_name"],
                serialized_context=s["context"],
            )
        return schedules

    @_client_step("DBOSClient.getSchedule")
    def get_schedule(self, name: str) -> Optional[WorkflowSchedule]:
        """Return the schedule with the given name, or ``None`` if it does not exist."""
        check_async("DBOSClient.get_schedule", warn=True)
        schedule = _retried_in_workflow(
            self._sys_db, lambda: self._sys_db.get_schedule(name)
        )
        if schedule is not None:
            schedule["context"] = safe_deserialize_schedule_context(
                self._sys_db.serializer,
                schedule["schedule_name"],
                serialized_context=schedule["context"],
            )
        return schedule

    @_client_step("DBOSClient.deleteSchedule")
    def delete_schedule(self, name: str) -> None:
        """Delete the schedule with the given name. No-op if it does not exist."""
        check_async("DBOSClient.delete_schedule", warn=True)
        _retried_in_workflow(self._sys_db, lambda: self._sys_db.delete_schedule(name))

    @_client_step("DBOSClient.createSchedule")
    async def create_schedule_async(
        self,
        *,
        schedule_name: str,
        workflow_name: str,
        schedule: str,
        context: Any = None,
        workflow_class_name: Optional[str] = None,
        automatic_backfill: bool = False,
        cron_timezone: Optional[str] = None,
        queue_name: Optional[str] = None,
        application_name: Optional[str] = None,
        shard_key: Optional[str] = None,
        object_name: Optional[str] = None,
        object_id: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> None:
        """Async version of :meth:`create_schedule`."""
        await asyncio.to_thread(
            self.create_schedule,
            schedule_name=schedule_name,
            workflow_name=workflow_name,
            schedule=schedule,
            context=context,
            workflow_class_name=workflow_class_name,
            automatic_backfill=automatic_backfill,
            cron_timezone=cron_timezone,
            queue_name=queue_name,
            application_name=application_name,
            shard_key=shard_key,
            object_name=object_name,
            object_id=object_id,
            queue_partition_key=queue_partition_key,
        )

    @_client_step("DBOSClient.listSchedules")
    async def list_schedules_async(
        self,
        *,
        status: Optional[Union[str, List[str]]] = None,
        workflow_name: Optional[Union[str, List[str]]] = None,
        schedule_name_prefix: Optional[Union[str, List[str]]] = None,
        application_name: Optional[Union[str, List[str]]] = None,
    ) -> List[WorkflowSchedule]:
        """Async version of :meth:`list_schedules`."""
        return await asyncio.to_thread(
            self.list_schedules,
            status=status,
            workflow_name=workflow_name,
            schedule_name_prefix=schedule_name_prefix,
            application_name=application_name,
        )

    @_client_step("DBOSClient.getSchedule")
    async def get_schedule_async(self, name: str) -> Optional[WorkflowSchedule]:
        """Async version of :meth:`get_schedule`."""
        return await asyncio.to_thread(self.get_schedule, name)

    @_client_step("DBOSClient.deleteSchedule")
    async def delete_schedule_async(self, name: str) -> None:
        """Async version of :meth:`delete_schedule`."""
        await asyncio.to_thread(self.delete_schedule, name)

    @_client_step("DBOSClient.pauseSchedule")
    def pause_schedule(self, name: str) -> None:
        """Pause the schedule with the given name. A paused schedule does not fire."""
        check_async("DBOSClient.pause_schedule", warn=True)
        _retried_in_workflow(self._sys_db, lambda: self._sys_db.pause_schedule(name))

    @_client_step("DBOSClient.pauseSchedule")
    async def pause_schedule_async(self, name: str) -> None:
        """Async version of :meth:`pause_schedule`."""
        await asyncio.to_thread(self.pause_schedule, name)

    @_client_step("DBOSClient.resumeSchedule")
    def resume_schedule(self, name: str) -> None:
        """Resume a paused schedule so it begins firing again."""
        check_async("DBOSClient.resume_schedule", warn=True)
        _retried_in_workflow(self._sys_db, lambda: self._sys_db.resume_schedule(name))

    @_client_step("DBOSClient.resumeSchedule")
    async def resume_schedule_async(self, name: str) -> None:
        """Async version of :meth:`resume_schedule`."""
        await asyncio.to_thread(self.resume_schedule, name)

    @_client_step("DBOSClient.applySchedules")
    def apply_schedules(
        self,
        schedules: List[ClientScheduleInput],
    ) -> None:
        """
        Atomically create or replace a set of schedules.

        Args:
            schedules: A list of schedule inputs, each containing the required fields ``schedule_name``, ``workflow_name``, and ``schedule`` (cron), plus optional fields including ``context``.

        Raises:
            DBOSException: If a cron expression is invalid
        """
        check_async("DBOSClient.apply_schedules", warn=True)
        to_apply: List[WorkflowSchedule] = []
        for i, entry in enumerate(schedules):
            if "schedule_name" not in entry:
                raise DBOSException(
                    f"Schedule entry {i} is missing required field 'schedule_name'"
                )
            if "workflow_name" not in entry:
                raise DBOSException(
                    f"Schedule entry {i} is missing required field 'workflow_name'"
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
            _validate_schedule_target(
                entry.get("object_name"),
                entry.get("object_id"),
                entry.get("workflow_class_name"),
                entry.get("queue_name"),
                entry.get("queue_partition_key"),
            )
            to_apply.append(
                WorkflowSchedule(
                    schedule_id=generate_uuid(),
                    schedule_name=entry["schedule_name"],
                    workflow_name=entry["workflow_name"],
                    workflow_class_name=entry.get("workflow_class_name"),
                    schedule=cron,
                    status="ACTIVE",
                    context=self._sys_db.serializer.serialize(entry.get("context")),
                    last_fired_at=None,
                    automatic_backfill=entry.get("automatic_backfill", False),
                    cron_timezone=cron_timezone,
                    queue_name=entry.get("queue_name"),
                    application_name=entry.get(
                        "application_name", self._sys_db.app_name
                    ),
                    shard_key=entry.get("shard_key"),
                    object_name=entry.get("object_name"),
                    object_id=entry.get("object_id"),
                    queue_partition_key=entry.get("queue_partition_key"),
                )
            )

        def apply() -> None:
            with self._sys_db.engine.begin() as c:
                # Sorted, so concurrent writers lock schedule rows in one order.
                for sched in sorted(to_apply, key=lambda s: s["schedule_name"]):
                    self._check_schedule_queue(c, sched)
                    self._sys_db.upsert_schedule(sched, conn=c)

        _retried_in_workflow(self._sys_db, apply)

    @_client_step("DBOSClient.applySchedules")
    async def apply_schedules_async(
        self,
        schedules: List[ClientScheduleInput],
    ) -> None:
        """Async version of :meth:`apply_schedules`."""
        await asyncio.to_thread(self.apply_schedules, schedules)

    def backfill_schedule(
        self, schedule_name: str, start: datetime, end: datetime
    ) -> List["WorkflowHandle[None]"]:
        """
        Enqueue all executions of a schedule that would have run between ``start`` and ``end``.

        Each execution uses the same deterministic workflow ID as the live scheduler,
        so already-executed times are skipped. Must not be called from a workflow body;
        call it from a step.

        Args:
            schedule_name: Name of an existing schedule
            start: Start of the backfill window (exclusive)
            end: End of the backfill window (exclusive)

        Returns:
            A list of workflow handles for each enqueued execution.

        Raises:
            DBOSException: If called from a workflow body or the schedule does not exist
        """
        refuse_in_workflow_body("DBOSClient.backfill_schedule")
        workflow_ids = backfill_schedule(self._sys_db, schedule_name, start, end)
        shard_key = schedule_shard_key(self._sys_db, schedule_name)
        return [
            WorkflowHandleClientPolling[None](wf_id, self._sys_db, shard_key=shard_key)
            for wf_id in workflow_ids
        ]

    def trigger_schedule(self, schedule_name: str) -> "WorkflowHandle[None]":
        """
        Immediately enqueue the scheduled workflow at the current time.

        Must not be called from a workflow body; call it from a step.

        Args:
            schedule_name: Name of an existing schedule

        Returns:
            A workflow handle for the enqueued execution.

        Raises:
            DBOSException: If called from a workflow body or the schedule does not exist
        """
        refuse_in_workflow_body("DBOSClient.trigger_schedule")
        workflow_id = trigger_schedule(self._sys_db, schedule_name)
        return WorkflowHandleClientPolling[None](
            workflow_id,
            self._sys_db,
            shard_key=schedule_shard_key(self._sys_db, schedule_name),
        )

    # ── Application Version API ─────────────────────────────────

    @_client_step("DBOSClient.listApplicationVersions")
    def list_application_versions(self) -> List[VersionInfo]:
        """Return all application versions ordered by timestamp descending."""
        check_async("DBOSClient.list_application_versions", warn=True)
        return self._sys_db.list_application_versions()

    @_client_step("DBOSClient.getLatestApplicationVersion")
    def get_latest_application_version(self) -> VersionInfo:
        """Return the latest application version."""
        check_async("DBOSClient.get_latest_application_version", warn=True)
        return self._sys_db.get_latest_application_version()

    @_client_step("DBOSClient.setLatestApplicationVersion")
    def set_latest_application_version(
        self, version_name: str, *, application_name: Optional[str] = None
    ) -> None:
        """Set a version as the latest by updating its timestamp to now.

        :param application_name: The application to act as. Defaults to this
            caller's. Version names are global, so promoting one registered by
            a different application raises.
        """
        check_async("DBOSClient.set_latest_application_version", warn=True)
        _retried_in_workflow(
            self._sys_db,
            lambda: self._sys_db.update_application_version_timestamp(
                version_name,
                int(time.time() * 1000),
                application_name=application_name,
            ),
        )

    @_client_step("DBOSClient.listApplicationVersions")
    async def list_application_versions_async(self) -> List[VersionInfo]:
        """Async version of :meth:`list_application_versions`."""
        return await asyncio.to_thread(self.list_application_versions)

    @_client_step("DBOSClient.getLatestApplicationVersion")
    async def get_latest_application_version_async(self) -> VersionInfo:
        """Async version of :meth:`get_latest_application_version`."""
        return await asyncio.to_thread(self.get_latest_application_version)

    @_client_step("DBOSClient.setLatestApplicationVersion")
    async def set_latest_application_version_async(
        self, version_name: str, *, application_name: Optional[str] = None
    ) -> None:
        """Async version of :meth:`set_latest_application_version`."""
        await asyncio.to_thread(
            lambda: self.set_latest_application_version(
                version_name, application_name=application_name
            )
        )

    # ── Application Rename API ──────────────────────────────────

    @_client_step("DBOSClient.renameApplication")
    def rename_application(
        self,
        old_name: Optional[str],
        new_name: str,
        *,
        batch_size: Optional[int] = DEFAULT_RENAME_BATCH_SIZE,
        adopt_unclaimed_rows: bool = False,
    ) -> ApplicationRowCounts:
        """Give an application ownership of rows another name holds, rows nobody holds,
        or both. Do not run while your application is running.

        :param old_name: The application's previous name. ``None`` moves nothing
            but the unclaimed rows, so it requires ``adopt_unclaimed_rows``.
        :param new_name: The application that ends up owning the rows.
        :param batch_size: Terminal workflows and steps are re-owned this many at
            a time. ``None`` moves them in a single transaction.
        :param adopt_unclaimed_rows: Also take rows no application owns
            (``application_name=NULL``). Default to ``False``.

        :returns: The number of rows moved, by table.
        """
        check_async("DBOSClient.rename_application", warn=True)
        return self._sys_db.rename_application(
            old_name,
            new_name,
            batch_size=batch_size,
            adopt_unclaimed_rows=adopt_unclaimed_rows,
        )

    @_client_step("DBOSClient.renameApplication")
    async def rename_application_async(
        self,
        old_name: Optional[str],
        new_name: str,
        *,
        batch_size: Optional[int] = DEFAULT_RENAME_BATCH_SIZE,
        adopt_unclaimed_rows: bool = False,
    ) -> ApplicationRowCounts:
        """Async version of :meth:`rename_application`."""
        return await asyncio.to_thread(
            lambda: self._sys_db.rename_application(
                old_name,
                new_name,
                batch_size=batch_size,
                adopt_unclaimed_rows=adopt_unclaimed_rows,
            )
        )

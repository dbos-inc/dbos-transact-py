import asyncio
import math
import random
import sys
import threading
import time
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Coroutine,
    List,
    Literal,
    Optional,
    TypedDict,
)

QueueConflictResolution = Literal[
    "update_if_latest_version", "always_update", "never_update"
]

from sqlalchemy.exc import DBAPIError, OperationalError

from dbos._context import DBOSContext, get_local_dbos_context
from dbos._error import DBOSException, DBOSRecoveryError
from dbos._logger import dbos_logger
from dbos._shard_keys import shard_key_scope
from dbos._utils import INTERNAL_QUEUE_NAME, GlobalParams, check_async, generate_uuid

from ._core import P, R, execute_dequeued_workflow, start_workflow, start_workflow_async

if TYPE_CHECKING:
    from ._dbos import DBOS, WorkflowHandle, WorkflowHandleAsync
    from ._sys_db import SystemDatabase


DEFAULT_QUEUE_POLLING_INTERVAL_SEC = 1.0
# How long a queue polls at the default interval after hearing a wake: half a second past the longest a process holds
# its next wake after hearing one (PostgresSystemDatabase._queue_wake_min_interval_sec, times two).
QUEUE_WAKE_WARM_SEC = 2.5

# DBOS's own queues are named under this prefix, so users may not claim it.
RESERVED_QUEUE_NAME_PREFIX = "_dbos_"

# Presented by DBOS when it builds a Queue. Module-private and unguessable, so
# the exported Queue is usable as a type but not as a constructor: a queue can
# only come from DBOS.register_queue or DBOS.retrieve_queue.
_INTERNAL_QUEUE_CONSTRUCTION = object()


class QueueRateLimit(TypedDict):
    """
    Limit the maximum number of workflows from this queue that can be started in a given period.

    If the limit is 5 and the period is 10, no more than 5 functions can be
    started per 10 seconds.
    """

    limit: int
    period: float


class Queue:
    """
    Workflow queue.

    Workflow queues allow workflows to be started at a later time, based on
    concurrency and rate limits. A queue is declared with
    ``DBOS.register_queue`` and looked up with ``DBOS.retrieve_queue``.
    """

    def __init__(
        self,
        name: str,
        concurrency: Optional[int] = None,
        limiter: Optional[QueueRateLimit] = None,
        *,  # Disable positional arguments from here on
        worker_concurrency: Optional[int] = None,
        global_concurrency: Optional[int] = None,
        partition_concurrency: Optional[int] = None,
        partition_worker_concurrency: Optional[int] = None,
        partition_limiter: Optional[QueueRateLimit] = None,
        polling_interval_sec: float = DEFAULT_QUEUE_POLLING_INTERVAL_SEC,
        database_backed_queue: bool = False,
        client_system_database: Optional["SystemDatabase"] = None,
        application_name: Optional[str] = None,
        # Proof the caller is DBOS itself; see _INTERNAL_QUEUE_CONSTRUCTION.
        token: object = None,
    ) -> None:
        if token is not _INTERNAL_QUEUE_CONSTRUCTION:
            raise DBOSException(
                "Queue objects cannot be constructed directly. Declare a queue "
                "with DBOS.register_queue(name, ...) and look one up with "
                "DBOS.retrieve_queue(name)."
            )
        self.name = name
        self.database_backed_queue = database_backed_queue
        # Owner from the queues table; None for internal and pre-upgrade queues.
        self.application_name = application_name
        # When set, getters/setters use this SystemDatabase instead of the
        # DBOS singleton's. This allows a DBOSClient to manipulate queues
        # without depending on a launched DBOS process.
        self._client_system_database = client_system_database
        self._concurrency = (
            concurrency if global_concurrency is None else global_concurrency
        )
        self._worker_concurrency = worker_concurrency
        self._limiter = limiter
        self._partition_concurrency = partition_concurrency
        self._partition_worker_concurrency = partition_worker_concurrency
        self._partition_limiter = partition_limiter
        self._polling_interval_sec = polling_interval_sec

    @staticmethod
    def _validate_queue(
        *,
        name: str,
        concurrency: Optional[int],
        worker_concurrency: Optional[int],
        polling_interval_sec: float,
        limiter: Optional[QueueRateLimit],
        global_concurrency: Optional[int] = None,
        partition_concurrency: Optional[int] = None,
        partition_worker_concurrency: Optional[int] = None,
        partition_limiter: Optional[QueueRateLimit] = None,
    ) -> None:
        """Validate queue configuration parameters, raising ValueError on bad input."""
        if name.startswith(RESERVED_QUEUE_NAME_PREFIX):
            raise ValueError(
                f"Queue name {name} is reserved: names starting with "
                f"'{RESERVED_QUEUE_NAME_PREFIX}' belong to DBOS's internal queues."
            )
        if concurrency is not None and global_concurrency is not None:
            raise ValueError(
                "concurrency is deprecated in favor of global_concurrency; set only one of them"
            )
        if partition_concurrency is not None and partition_concurrency < 1:
            raise ValueError("partition_concurrency must be at least 1")
        if (
            partition_worker_concurrency is not None
            and partition_worker_concurrency < 1
        ):
            raise ValueError("partition_worker_concurrency must be at least 1")
        if partition_limiter is not None and (
            partition_limiter.get("limit") is None
            or partition_limiter.get("period") is None
        ):
            raise ValueError("partition_limiter must specify both 'limit' and 'period'")
        if (
            partition_worker_concurrency is not None
            and partition_concurrency is not None
            and partition_worker_concurrency > partition_concurrency
        ):
            raise ValueError(
                "partition_concurrency must be greater than or equal to partition_worker_concurrency"
            )
        if (
            partition_worker_concurrency is not None
            and worker_concurrency is not None
            and partition_worker_concurrency > worker_concurrency
        ):
            raise ValueError(
                "worker_concurrency must be greater than or equal to partition_worker_concurrency"
            )
        queue_concurrency = (
            concurrency if global_concurrency is None else global_concurrency
        )
        if (
            worker_concurrency is not None
            and queue_concurrency is not None
            and worker_concurrency > queue_concurrency
        ):
            raise ValueError(
                "concurrency must be greater than or equal to worker_concurrency"
            )
        if (
            partition_concurrency is not None
            and queue_concurrency is not None
            and partition_concurrency > queue_concurrency
        ):
            raise ValueError(
                "global_concurrency must be greater than or equal to partition_concurrency"
            )
        if (
            partition_worker_concurrency is not None
            and queue_concurrency is not None
            and partition_worker_concurrency > queue_concurrency
        ):
            raise ValueError(
                "concurrency must be greater than or equal to partition_worker_concurrency"
            )
        if polling_interval_sec <= 0.0:
            raise ValueError("polling_interval_sec must be positive")
        if limiter is not None and (
            limiter.get("limit") is None or limiter.get("period") is None
        ):
            raise ValueError("limiter must specify both 'limit' and 'period'")

    def _has_partition_limits(self, **overrides: Any) -> bool:
        """True when any per-partition limit is set, with these fields taking these values."""
        values: dict[str, Any] = {
            "_partition_concurrency": self._partition_concurrency,
            "_partition_worker_concurrency": self._partition_worker_concurrency,
            "_partition_limiter": self._partition_limiter,
        }
        values.update(overrides)
        return any(value is not None for value in values.values())

    def _check_concurrency_bounds(self, value: Optional[int]) -> None:
        """Validate a new concurrency against the cached sibling limits."""
        if value is None:
            return
        if self._worker_concurrency is not None and self._worker_concurrency > value:
            raise ValueError(
                "worker_concurrency must be less than or equal to concurrency"
            )
        if (
            self._partition_concurrency is not None
            and self._partition_concurrency > value
        ):
            raise ValueError(
                "partition_concurrency must be less than or equal to global_concurrency"
            )
        if (
            self._partition_worker_concurrency is not None
            and self._partition_worker_concurrency > value
        ):
            raise ValueError(
                "partition_worker_concurrency must be less than or equal to concurrency"
            )

    def _require_database_backed(self) -> None:
        if not self.database_backed_queue:
            raise DBOSException(
                f"Cannot configure queue {self.name}: dynamic configuration is "
                "only supported for queues registered via DBOS.register_queue."
            )

    def _sys_db(self) -> "SystemDatabase":
        if self._client_system_database is not None:
            return self._client_system_database
        from ._dbos import _get_dbos_instance

        return _get_dbos_instance()._sys_db

    def _read_from_db(self) -> "Queue":
        latest = self._sys_db().get_queue(
            self.name, client_system_database=self._client_system_database
        )
        if latest is None:
            raise DBOSException(f"Queue {self.name} not found in the database")
        return latest

    def _write_to_db(self, fields: dict[str, Any]) -> None:
        self._sys_db().update_queue(self.name, fields)

    def _to_checkpoint(self) -> dict[str, Any]:
        """This queue's configuration as plain data, so a workflow step can checkpoint
        it under any serializer and rebuild it on replay with _from_checkpoint."""
        return {
            "name": self.name,
            "application_name": self.application_name,
            "concurrency": self._concurrency,
            "worker_concurrency": self._worker_concurrency,
            "limiter": dict(self._limiter) if self._limiter else None,
            "partition_concurrency": self._partition_concurrency,
            "partition_worker_concurrency": self._partition_worker_concurrency,
            "partition_limiter": (
                dict(self._partition_limiter) if self._partition_limiter else None
            ),
            "polling_interval_sec": self._polling_interval_sec,
        }

    @staticmethod
    def _from_checkpoint(
        data: dict[str, Any],
        *,
        client_system_database: Optional["SystemDatabase"] = None,
    ) -> "Queue":
        """Rebuild a database-backed queue from _to_checkpoint's output, bound to
        client_system_database when a client rebuilds it."""
        return Queue(
            data["name"],
            data["concurrency"],
            data["limiter"],
            worker_concurrency=data["worker_concurrency"],
            partition_concurrency=data["partition_concurrency"],
            partition_worker_concurrency=data["partition_worker_concurrency"],
            partition_limiter=data["partition_limiter"],
            polling_interval_sec=data["polling_interval_sec"],
            application_name=data["application_name"],
            database_backed_queue=True,
            client_system_database=client_system_database,
            token=_INTERNAL_QUEUE_CONSTRUCTION,
        )

    def _refresh_fields(self, latest: "Queue") -> None:
        """Copy every cached configuration field from ``latest`` into ``self``."""
        self._concurrency = latest._concurrency
        self._worker_concurrency = latest._worker_concurrency
        self._limiter = latest._limiter
        self._partition_concurrency = latest._partition_concurrency
        self._partition_worker_concurrency = latest._partition_worker_concurrency
        self._partition_limiter = latest._partition_limiter
        self._polling_interval_sec = latest._polling_interval_sec
        self.application_name = latest.application_name

    async def _configure_thread_pool(self) -> None:
        """Route ``asyncio.to_thread`` through DBOS's executor for DBOS-bound
        queues. Client-bound queues use the loop's default executor."""
        if self._client_system_database is None:
            from ._dbos import DBOS

            await DBOS._configure_asyncio_thread_pool()

    @property
    def concurrency(self) -> Optional[int]:
        """Deprecated. Use global_concurrency."""
        if self.database_backed_queue:
            check_async(
                "Queue.concurrency",
                alternative="Queue.get_concurrency_async",
                warn=True,
            )
            self._refresh_fields(self._read_from_db())
        return self._concurrency

    async def get_concurrency_async(self) -> Optional[int]:
        """Deprecated. Use get_global_concurrency_async."""
        if self.database_backed_queue:
            await self._configure_thread_pool()
            self._refresh_fields(await asyncio.to_thread(self._read_from_db))
        return self._concurrency

    def _set_concurrency(
        self, value: Optional[int], method_name: str, async_alternative: str
    ) -> None:
        self._require_database_backed()
        check_async(method_name, alternative=async_alternative, warn=True)
        # Refresh the local cache so the cross-field check below validates
        # against the latest worker_concurrency stored in the database.
        self._refresh_fields(self._read_from_db())
        self._check_concurrency_bounds(value)
        self._write_to_db({"concurrency": value})
        self._concurrency = value

    def set_concurrency(self, value: Optional[int]) -> None:
        """Deprecated. Use set_global_concurrency."""
        self._set_concurrency(
            value, "Queue.set_concurrency", "Queue.set_concurrency_async"
        )

    async def set_concurrency_async(self, value: Optional[int]) -> None:
        """Deprecated. Use set_global_concurrency_async."""
        await self._configure_thread_pool()
        await asyncio.to_thread(self.set_concurrency, value)

    @property
    def global_concurrency(self) -> Optional[int]:
        if self.database_backed_queue:
            check_async(
                "Queue.global_concurrency",
                alternative="Queue.get_global_concurrency_async",
                warn=True,
            )
            self._refresh_fields(self._read_from_db())
        return self._concurrency

    async def get_global_concurrency_async(self) -> Optional[int]:
        if self.database_backed_queue:
            await self._configure_thread_pool()
            self._refresh_fields(await asyncio.to_thread(self._read_from_db))
        return self._concurrency

    def set_global_concurrency(self, value: Optional[int]) -> None:
        self._set_concurrency(
            value, "Queue.set_global_concurrency", "Queue.set_global_concurrency_async"
        )

    async def set_global_concurrency_async(self, value: Optional[int]) -> None:
        await self._configure_thread_pool()
        await asyncio.to_thread(self.set_global_concurrency, value)

    @property
    def partition_concurrency(self) -> Optional[int]:
        if self.database_backed_queue:
            check_async(
                "Queue.partition_concurrency",
                alternative="Queue.get_partition_concurrency_async",
                warn=True,
            )
            self._refresh_fields(self._read_from_db())
        return self._partition_concurrency

    async def get_partition_concurrency_async(self) -> Optional[int]:
        if self.database_backed_queue:
            await self._configure_thread_pool()
            self._refresh_fields(await asyncio.to_thread(self._read_from_db))
        return self._partition_concurrency

    def set_partition_concurrency(self, value: Optional[int]) -> None:
        self._require_database_backed()
        check_async("Queue.set_partition_concurrency", warn=True)
        if value is not None and value < 1:
            raise ValueError("partition_concurrency must be at least 1")
        self._refresh_fields(self._read_from_db())
        if value is not None:
            if self._concurrency is not None and value > self._concurrency:
                raise ValueError(
                    "partition_concurrency must be less than or equal to global_concurrency"
                )
            if (
                self._partition_worker_concurrency is not None
                and self._partition_worker_concurrency > value
            ):
                raise ValueError(
                    "partition_concurrency must be greater than or equal to partition_worker_concurrency"
                )
        self._write_to_db(
            {
                "partition_concurrency": value,
                # Legacy column, still read by other SDKs: keep it in step with the limits.
                "partition_queue": self._has_partition_limits(
                    _partition_concurrency=value
                ),
            }
        )
        self._partition_concurrency = value

    async def set_partition_concurrency_async(self, value: Optional[int]) -> None:
        await self._configure_thread_pool()
        await asyncio.to_thread(self.set_partition_concurrency, value)

    @property
    def partition_worker_concurrency(self) -> Optional[int]:
        if self.database_backed_queue:
            check_async(
                "Queue.partition_worker_concurrency",
                alternative="Queue.get_partition_worker_concurrency_async",
                warn=True,
            )
            self._refresh_fields(self._read_from_db())
        return self._partition_worker_concurrency

    async def get_partition_worker_concurrency_async(self) -> Optional[int]:
        if self.database_backed_queue:
            await self._configure_thread_pool()
            self._refresh_fields(await asyncio.to_thread(self._read_from_db))
        return self._partition_worker_concurrency

    def set_partition_worker_concurrency(self, value: Optional[int]) -> None:
        self._require_database_backed()
        check_async("Queue.set_partition_worker_concurrency", warn=True)
        if value is not None and value < 1:
            raise ValueError("partition_worker_concurrency must be at least 1")
        self._refresh_fields(self._read_from_db())
        if value is not None:
            if (
                self._partition_concurrency is not None
                and value > self._partition_concurrency
            ):
                raise ValueError(
                    "partition_worker_concurrency must be less than or equal to partition_concurrency"
                )
            if (
                self._worker_concurrency is not None
                and value > self._worker_concurrency
            ):
                raise ValueError(
                    "partition_worker_concurrency must be less than or equal to worker_concurrency"
                )
            if self._concurrency is not None and value > self._concurrency:
                raise ValueError(
                    "partition_worker_concurrency must be less than or equal to concurrency"
                )
        self._write_to_db(
            {
                "partition_worker_concurrency": value,
                "partition_queue": self._has_partition_limits(
                    _partition_worker_concurrency=value
                ),
            }
        )
        self._partition_worker_concurrency = value

    async def set_partition_worker_concurrency_async(
        self, value: Optional[int]
    ) -> None:
        await self._configure_thread_pool()
        await asyncio.to_thread(self.set_partition_worker_concurrency, value)

    @property
    def partition_limiter(self) -> Optional[QueueRateLimit]:
        if self.database_backed_queue:
            check_async(
                "Queue.partition_limiter",
                alternative="Queue.get_partition_limiter_async",
                warn=True,
            )
            self._refresh_fields(self._read_from_db())
        return self._partition_limiter

    async def get_partition_limiter_async(self) -> Optional[QueueRateLimit]:
        if self.database_backed_queue:
            await self._configure_thread_pool()
            self._refresh_fields(await asyncio.to_thread(self._read_from_db))
        return self._partition_limiter

    def set_partition_limiter(self, value: Optional[QueueRateLimit]) -> None:
        self._require_database_backed()
        if value is not None and (
            value.get("limit") is None or value.get("period") is None
        ):
            raise ValueError("partition_limiter must specify both 'limit' and 'period'")
        check_async("Queue.set_partition_limiter", warn=True)
        # Refresh so the derived column below sees the latest partition limits.
        self._refresh_fields(self._read_from_db())
        self._write_to_db(
            {
                "partition_rate_limit_max": value["limit"] if value else None,
                "partition_rate_limit_period_sec": value["period"] if value else None,
                "partition_queue": self._has_partition_limits(_partition_limiter=value),
            }
        )
        self._partition_limiter = value

    async def set_partition_limiter_async(
        self, value: Optional[QueueRateLimit]
    ) -> None:
        await self._configure_thread_pool()
        await asyncio.to_thread(self.set_partition_limiter, value)

    @property
    def worker_concurrency(self) -> Optional[int]:
        if self.database_backed_queue:
            check_async(
                "Queue.worker_concurrency",
                alternative="Queue.get_worker_concurrency_async",
                warn=True,
            )
            self._refresh_fields(self._read_from_db())
        return self._worker_concurrency

    async def get_worker_concurrency_async(self) -> Optional[int]:
        if self.database_backed_queue:
            await self._configure_thread_pool()
            self._refresh_fields(await asyncio.to_thread(self._read_from_db))
        return self._worker_concurrency

    def set_worker_concurrency(self, value: Optional[int]) -> None:
        self._require_database_backed()
        check_async("Queue.set_worker_concurrency", warn=True)
        # Refresh the local cache so the cross-field check below validates
        # against the latest concurrency stored in the database.
        self._refresh_fields(self._read_from_db())
        if value is not None:
            if self._concurrency is not None and value > self._concurrency:
                raise ValueError(
                    "worker_concurrency must be less than or equal to concurrency"
                )
            if (
                self._partition_worker_concurrency is not None
                and self._partition_worker_concurrency > value
            ):
                raise ValueError(
                    "partition_worker_concurrency must be less than or equal to worker_concurrency"
                )
        self._write_to_db({"worker_concurrency": value})
        self._worker_concurrency = value

    async def set_worker_concurrency_async(self, value: Optional[int]) -> None:
        await self._configure_thread_pool()
        await asyncio.to_thread(self.set_worker_concurrency, value)

    @property
    def limiter(self) -> Optional[QueueRateLimit]:
        if self.database_backed_queue:
            check_async(
                "Queue.limiter", alternative="Queue.get_limiter_async", warn=True
            )
            self._refresh_fields(self._read_from_db())
        return self._limiter

    async def get_limiter_async(self) -> Optional[QueueRateLimit]:
        if self.database_backed_queue:
            await self._configure_thread_pool()
            self._refresh_fields(await asyncio.to_thread(self._read_from_db))
        return self._limiter

    def set_limiter(self, value: Optional[QueueRateLimit]) -> None:
        self._require_database_backed()
        if value is not None and (
            value.get("limit") is None or value.get("period") is None
        ):
            raise ValueError("limiter must specify both 'limit' and 'period'")
        check_async("Queue.set_limiter", warn=True)
        self._write_to_db(
            {
                "rate_limit_max": value["limit"] if value else None,
                "rate_limit_period_sec": value["period"] if value else None,
            }
        )
        self._limiter = value

    async def set_limiter_async(self, value: Optional[QueueRateLimit]) -> None:
        await self._configure_thread_pool()
        await asyncio.to_thread(self.set_limiter, value)

    @property
    def polling_interval_sec(self) -> float:
        if self.database_backed_queue:
            check_async(
                "Queue.polling_interval_sec",
                alternative="Queue.get_polling_interval_sec_async",
                warn=True,
            )
            self._refresh_fields(self._read_from_db())
        return self._polling_interval_sec

    async def get_polling_interval_sec_async(self) -> float:
        if self.database_backed_queue:
            await self._configure_thread_pool()
            self._refresh_fields(await asyncio.to_thread(self._read_from_db))
        return self._polling_interval_sec

    def set_polling_interval_sec(self, value: float) -> None:
        self._require_database_backed()
        if value <= 0.0:
            raise ValueError("polling_interval_sec must be positive")
        check_async("Queue.set_polling_interval_sec", warn=True)
        self._write_to_db({"polling_interval_sec": value})
        self._polling_interval_sec = value

    async def set_polling_interval_sec_async(self, value: float) -> None:
        await self._configure_thread_pool()
        await asyncio.to_thread(self.set_polling_interval_sec, value)

    def _require_dbos_bound(self) -> None:
        if self._client_system_database is not None:
            raise DBOSException(
                f"Cannot enqueue on queue {self.name} from a client-bound Queue "
                "object. Use DBOSClient.enqueue instead."
            )

    def enqueue(
        self, func: "Callable[P, R]", *args: P.args, **kwargs: P.kwargs
    ) -> "WorkflowHandle[R]":
        from ._dbos import _get_dbos_instance

        self._require_dbos_bound()
        dbos = _get_dbos_instance()
        return start_workflow(
            dbos, func, args, kwargs, queue_name=self.name, execute_workflow=False
        )

    async def enqueue_async(
        self,
        func: "Callable[P, Coroutine[Any, Any, R]]",
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> "WorkflowHandleAsync[R]":
        from ._dbos import _get_dbos_instance

        # To allow safe concurrent async operations, all context management
        # must run synchronously before the first `await`.
        child_ctx = DBOSContext.create_start_workflow_child(get_local_dbos_context())
        self._require_dbos_bound()
        dbos = _get_dbos_instance()
        await self._configure_thread_pool()
        return await start_workflow_async(
            dbos,
            child_ctx,
            func,
            args,
            kwargs,
            queue_name=self.name,
            execute_workflow=False,
        )


def queue_worker_thread(
    stop_event: threading.Event,
    dbos: "DBOS",
    queue: Queue,
    wake_event: Optional[threading.Event] = None,
) -> None:
    """Worker thread for processing a single queue. Setting wake_event ends its current wait."""
    if wake_event is None:
        wake_event = threading.Event()
    polling_interval = queue._polling_interval_sec
    # Whether any scope hit a serialization conflict during the current poll.
    contended = False
    # When this worker's last poll started, or the worker did: a wake heard just before it started makes it warm.
    last_poll = time.monotonic()

    def start_dequeued_workflows(workflow_ids: List[str], owner_xid: str) -> None:
        """Fetch the claimed workflows' statuses in one round trip, then dispatch each."""
        try:
            found = {
                status["workflow_uuid"]: status
                for status in dbos._sys_db.get_workflow_statuses(workflow_ids)
            }
        except Exception as e:
            dbos.logger.warning(f"Error fetching dequeued workflow statuses: {e}")
            found = {}
        for id in workflow_ids:
            try:
                status = found.get(id) or dbos._sys_db.get_workflow_status(id)
                if status is None:
                    raise DBOSRecoveryError(id, "Workflow status not found")
                execute_dequeued_workflow(dbos, status, owner_xid)
            except Exception as e:
                dbos.logger.error(f"Error executing workflow {id}: {e}")

    def worker_budget(q: Queue, running: int) -> int:
        """Room left under this worker's queue-wide concurrency limit, given how many of
        its workflows are already running or claimed."""
        if (
            q._partition_worker_concurrency is not None
            and q._partition_worker_concurrency <= 0
        ):
            return 0
        if q._worker_concurrency is None:
            return sys.maxsize
        return max(0, q._worker_concurrency - running)

    while not stop_event.is_set():
        # Reload database-backed queue config once per iteration so dynamic
        # changes (concurrency, polling interval, etc.) take effect without
        # a restart. If the row was deleted, exit the worker. An unsharded
        # worker reloads it in its poll below instead.
        if queue.database_backed_queue and dbos._sys_db.sharded:
            try:
                latest = dbos._sys_db.get_queue(queue.name)
            except Exception as e:
                dbos.logger.warning(
                    f"Exception reloading queue {queue.name} from database: {e}"
                )
                latest = queue
            if latest is None:
                dbos.logger.info(
                    f"Queue {queue.name} no longer exists in database, stopping worker"
                )
                return
            queue = latest

        min_polling_interval = queue._polling_interval_sec
        max_polling_interval = max(queue._polling_interval_sec, 120.0)
        polling_interval = max(
            min_polling_interval, min(polling_interval, max_polling_interval)
        )

        # Wait for the polling interval with jitter, or until woken.
        # While processes hold back wakes they'd send for this queue, as they heard one lately, it polls at the default
        # interval, unless its last poll hit a conflict. It's warm until a poll starts after that.
        interval = polling_interval * random.uniform(0.95, 1.05)
        heard = dbos._sys_db.queue_woken_at.get(queue.name, -math.inf)
        warm = last_poll < heard + QUEUE_WAKE_WARM_SEC
        if warm and not contended:
            # Jittered widely, as the workers a wake sent polling together would stay in step.
            interval = min(
                interval,
                DEFAULT_QUEUE_POLLING_INTERVAL_SEC * random.uniform(0.5, 1.5),
            )
        deadline = time.monotonic() + interval
        while wake_event.wait(timeout=max(0.0, deadline - time.monotonic())):
            wake_event.clear()
            if stop_event.is_set() or queue.name in dbos._queue_local_wakes:
                break
            # A wake heard from the database. A quiet queue's first poll is at a random point biased toward it: of the
            # workers it woke, one polls almost at once and the rest spread over the second.
            if not warm:
                phase = DEFAULT_QUEUE_POLLING_INTERVAL_SEC * random.uniform(0, 1) ** 2
                deadline = min(
                    deadline,
                    max(
                        last_poll + 0.5 * DEFAULT_QUEUE_POLLING_INTERVAL_SEC,
                        time.monotonic() + phase,
                    ),
                )
                warm = True
        if stop_event.is_set():
            return
        # Cleared before the poll, so a wake during it causes another.
        wake_event.clear()
        dbos._queue_local_wakes.discard(queue.name)
        last_poll = time.monotonic()

        # This worker's load for the whole poll: running workflows, snapshotted at first
        # use, plus every claim since.
        running: Optional[int] = None
        polled = 0

        def worker_load() -> int:
            nonlocal running
            if running is None:
                running = dbos._active_workflows_set.count_for_queue(queue.name)
            return running + polled

        def dequeue() -> None:
            nonlocal contended, polled
            owner_xid: Optional[str] = None
            try:
                if not queue._has_partition_limits():
                    owner_xid = generate_uuid()
                    dequeued_workflows, _ = dbos._sys_db.start_queued_workflows(
                        queue,
                        GlobalParams.executor_id,
                        GlobalParams.app_version,
                        None,
                        worker_load(),
                        owner_xid=owner_xid,
                        is_latest_version=is_latest_version,
                    )
                    polled += len(dequeued_workflows)
                    start_dequeued_workflows(dequeued_workflows, owner_xid)
                elif (
                    queue._partition_concurrency == 1
                    and queue._concurrency is None
                    and queue._limiter is None
                    and queue._partition_limiter is None
                ):
                    # Optimization: Batch dequeue if partition concurrency is 1
                    max_tasks = worker_budget(queue, worker_load())
                    if max_tasks > 0:
                        owner_xid = generate_uuid()
                        dequeued_workflows = (
                            dbos._sys_db.start_queued_partitioned_workflows(
                                queue,
                                GlobalParams.executor_id,
                                GlobalParams.app_version,
                                max_tasks,
                                owner_xid=owner_xid,
                                is_latest_version=is_latest_version,
                            )
                        )
                        polled += len(dequeued_workflows)
                        start_dequeued_workflows(dequeued_workflows, owner_xid)
                else:
                    # Room left under the queue-wide limit; each claim still rechecks it in its own transaction.
                    global_budget = sys.maxsize
                    if queue._concurrency is not None:
                        global_budget = (
                            queue._concurrency
                            - dbos._sys_db.count_pending_queue_workflows(queue.name)
                        )
                    # Iterate through partitions one at a time in random order to prevent starvation.
                    partition_keys = (
                        dbos._sys_db.get_queue_partitions(queue.name)
                        if global_budget > 0
                        else []
                    )
                    random.shuffle(partition_keys)
                    claimed = 0
                    for key in partition_keys:
                        if (
                            worker_budget(queue, worker_load()) <= 0
                            or claimed >= global_budget
                        ):
                            break
                        owner_xid = generate_uuid()
                        try:
                            dequeued_workflows, stop_reason = (
                                dbos._sys_db.start_queued_workflows(
                                    queue,
                                    GlobalParams.executor_id,
                                    GlobalParams.app_version,
                                    key,
                                    worker_load(),
                                    dbos._active_workflows_set.count_for_partition(
                                        queue.name, key
                                    ),
                                    owner_xid=owner_xid,
                                    is_latest_version=is_latest_version,
                                )
                            )
                        except DBAPIError as e:
                            # Lock held or claim raced by another worker: skip just this partition, no queue-wide backoff.
                            if dbos._sys_db.is_lock_conflict(
                                e
                            ) or dbos._sys_db.is_serialization_conflict(e):
                                continue
                            raise
                        claimed += len(dequeued_workflows)
                        polled += len(dequeued_workflows)
                        start_dequeued_workflows(dequeued_workflows, owner_xid)
                        # A queue-wide limit (e.g. filled by peers since the snapshot) leaves every other partition empty too.
                        if stop_reason in ("concurrency", "limiter"):
                            break
                        # With a queue-wide limit the claim lock spans the queue, so every other partition is held too.
                        if stop_reason == "claim_lock" and (
                            queue._concurrency is not None or queue._limiter is not None
                        ):
                            break
            except DBAPIError as e:
                if dbos._sys_db.is_lock_conflict(e):
                    # Another worker is dequeueing this queue right now; retry next
                    # poll without backing off.
                    dbos.logger.debug(
                        f"Queue {queue.name} is locked by another worker; retrying next poll."
                    )
                elif dbos._sys_db.is_serialization_conflict(e):
                    # Backed off once per poll below, however many scopes conflicted.
                    contended = True
                else:
                    if isinstance(e, OperationalError) or not stop_event.is_set():
                        # Other database errors stay quiet while stopping, like any other exception.
                        dbos.logger.warning(
                            f"Exception encountered in queue thread for {queue.name}: {e}"
                        )
                    # The claim may have committed with its reply lost: start what its token holds.
                    if owner_xid is not None:
                        lost = dbos._sys_db.get_claimed_workflows(queue.name, owner_xid)
                        polled += len(lost)
                        start_dequeued_workflows(lost, owner_xid)
            except Exception as e:
                if not stop_event.is_set():
                    # Only print the error if the thread is not stopping
                    dbos.logger.warning(
                        f"Exception encountered in queue thread for {queue.name}: {e}"
                    )

        # Each scope dequeues independently; a sharded system database has one per shard key with work.
        is_latest_version: Optional[bool] = None
        if not dbos._sys_db.sharded:
            # One transaction reloads the config and checks for enqueued work, so an idle poll costs one commit and skips the dequeue.
            try:
                # The budget is checked against the reloaded config, inside the poll.
                latest, scopes = dbos._sys_db.poll_queue(
                    queue, has_room=lambda q: worker_budget(q, worker_load()) > 0
                )
            except Exception as e:
                if not stop_event.is_set():
                    dbos.logger.warning(f"Exception polling queue {queue.name}: {e}")
                latest, scopes = queue, []
            if latest is None:
                dbos.logger.info(
                    f"Queue {queue.name} no longer exists in database, stopping worker"
                )
                return
            queue = latest
        else:
            try:
                scopes = dbos._sys_db.dequeue_scopes(queue.name)
                # A sharded database keeps the version row under another key, so read it once per poll outside the claims.
                if scopes:
                    is_latest_version = dbos._sys_db._is_latest_version(
                        GlobalParams.app_version
                    )
            except Exception as e:
                if not stop_event.is_set():
                    dbos.logger.warning(
                        f"Exception finding work for queue {queue.name}: {e}"
                    )
                scopes = []
        random.shuffle(scopes)
        contended = False
        for scope in scopes:
            # The shuffle gives the keys skipped once the worker is full their turn on later polls.
            if stop_event.is_set() or worker_budget(queue, worker_load()) <= 0:
                break
            with shard_key_scope(scope):
                dequeue()
        if contended:
            # If a serialization error is encountered, increase the polling interval
            polling_interval = min(max_polling_interval, polling_interval * 2.0)
            dbos.logger.warning(
                f"Contention detected in queue thread for {queue.name}. Increasing polling interval to {polling_interval:.2f}."
            )

        # Attempt to scale back the polling interval on each iteration
        polling_interval = max(min_polling_interval, polling_interval * 0.9)


def queue_thread(stop_event: threading.Event, dbos: "DBOS") -> None:
    """Main queue manager thread that spawns and monitors worker threads for each queue."""
    queue_threads: dict[str, threading.Thread] = {}
    # Check interval for monitoring queue registration changes
    check_interval = 1.0

    log_queues(dbos, dbos._listening_queues)

    while not stop_event.is_set():
        current_queues: dict[str, Queue] = {}
        listening_set = (
            set(dbos._listening_queues) if dbos._listening_queues is not None else None
        )
        try:
            for queue in dbos._sys_db.list_queues(
                application_name=dbos._sys_db.app_name
            ):
                if listening_set is not None and queue.name not in listening_set:
                    continue
                if queue.name in queue_threads and queue_threads[queue.name].is_alive():
                    continue
                current_queues[queue.name] = queue
        except Exception as e:
            dbos.logger.warning(f"Exception listing queues: {e}")

        # A user cannot name DBOS's own queues, so nothing else would ever dequeue them.
        current_queues[INTERNAL_QUEUE_NAME] = dbos._registry.get_internal_queue()
        for queue in dbos._registry.internal_queues():
            current_queues[queue.name] = queue

        # Start threads for new queues
        for queue_name, queue in current_queues.items():
            if (
                queue_name not in queue_threads
                or not queue_threads[queue_name].is_alive()
            ):
                thread = threading.Thread(
                    target=queue_worker_thread,
                    args=(stop_event, dbos, queue, dbos._queue_wake_event(queue_name)),
                    name=f"queue-worker-{queue_name}",
                    daemon=True,
                )
                thread.start()
                queue_threads[queue_name] = thread
                dbos.logger.debug(f"Started worker thread for queue: {queue_name}")

        # Wait for the check interval or stop event
        if stop_event.wait(timeout=check_interval):
            break

    # Join all queue worker threads
    dbos.logger.info("Stopping queue manager, joining all worker threads...")
    for queue_name, thread in queue_threads.items():
        if thread.is_alive():
            thread.join(timeout=10.0)  # Give each thread 10 seconds to finish
            if thread.is_alive():
                dbos.logger.debug(
                    f"Queue worker thread for {queue_name} did not stop in time"
                )
            else:
                dbos.logger.debug(
                    f"Queue worker thread for {queue_name} stopped successfully"
                )


def log_queue(q: Queue) -> None:
    """Log a single queue's name and its set parameters. Unset parameters
    are omitted, matching ``Queue: <name> (concurrency=…, worker_concurrency=…,
    limit=N/Ts, partition_concurrency=…)``."""
    opts = []
    if q._has_partition_limits():
        if q._concurrency is not None:
            opts.append(f"global_concurrency={q._concurrency}")
    elif q._concurrency is not None:
        opts.append(f"concurrency={q._concurrency}")
    if q._worker_concurrency is not None:
        opts.append(f"worker_concurrency={q._worker_concurrency}")
    if q._limiter is not None:
        opts.append(f"limit={q._limiter['limit']}/{q._limiter['period']}s")
    if q._partition_concurrency is not None:
        opts.append(f"partition_concurrency={q._partition_concurrency}")
    if q._partition_worker_concurrency is not None:
        opts.append(f"partition_worker_concurrency={q._partition_worker_concurrency}")
    if q._partition_limiter is not None:
        opts.append(
            f"partition_limit={q._partition_limiter['limit']}/{q._partition_limiter['period']}s"
        )
    opts_str = f" ({', '.join(opts)})" if opts else ""
    dbos_logger.info(f"Queue: {q.name}{opts_str}")


def log_queues(dbos: "DBOS", listening_queues: Optional[list[str]]) -> None:
    """Log all queues this process will listen to on DBOS launch.

    Applies the listen_queues filter if any, and excludes the internal queue.
    """
    # Seeded with the internal queues so poller-fed ones (e.g. Kafka) are still reported.
    queues: dict[str, Queue] = dict(dbos._registry.internal_queue_map)
    try:
        for q in dbos._sys_db.list_queues(application_name=dbos._sys_db.app_name):
            queues.setdefault(q.name, q)
    except Exception as e:
        dbos.logger.warning(f"Exception listing queues: {e}")

    if listening_queues is not None:
        # Poller-fed internal queues are always listened to, so reflect them here.
        listening_set = set(listening_queues) | {
            q.name for q in dbos._registry.internal_queues()
        }
        queues = {n: q for n, q in queues.items() if n in listening_set}

    queues.pop(INTERNAL_QUEUE_NAME, None)

    dbos.logger.info(f"Listening to {len(queues)} queues:")
    for q in queues.values():
        log_queue(q)

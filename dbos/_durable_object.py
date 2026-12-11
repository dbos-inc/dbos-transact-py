import asyncio
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple, Type, TypeVar

from ._context import DBOSContext, EnterDBOSStepCtx, snapshot_step_context
from ._error import DBOSException
from ._registrations import (
    DURABLE_OBJECT_INFO_ATTR,
    DurableObjectInfo,
    object_serialization_type,
)
from ._serialization import WorkflowSerializationFormat
from ._utils import check_async

_DO = TypeVar("_DO", bound="DurableObject")


def _durable_object_info(cls: type) -> Optional[DurableObjectInfo]:
    """The info @DBOS.durable_object set on this class itself; a parent's does not count."""
    info = cls.__dict__.get(DURABLE_OBJECT_INFO_ATTR)
    return info if isinstance(info, DurableObjectInfo) else None


class DurableObjectState:
    """One durable object's key/value state. In a workflow each call is a step that commits
    with its checkpoint in one transaction; elsewhere it is a plain read or write."""

    def __init__(
        self,
        object_name: str,
        object_id: str,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        self._object_name = object_name
        self._object_id = object_id
        # The object's format, for a write that names none.
        self._serialization_type = serialization_type

    def get(self, key: str, default: Any = None) -> Any:
        """Return the value stored under key, or default if none is."""
        check_async("DurableObjectState.get")
        return self._get(snapshot_step_context(), key, default)

    def set(
        self,
        key: str,
        value: Any,
        *,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """Store value under key, replacing any previous value."""
        check_async("DurableObjectState.set")
        self._set_many(
            snapshot_step_context(),
            "DBOS.objectState.set",
            {key: value},
            serialization_type,
        )

    def get_many(self, keys: Iterable[str]) -> Dict[str, Any]:
        """Return the values stored under keys, read at one point in time; unset keys are omitted."""
        check_async("DurableObjectState.get_many")
        return self._get_many(snapshot_step_context(), keys)

    def set_many(
        self,
        values: Mapping[str, Any],
        *,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """Store every value in one transaction, so readers see all of them or none."""
        check_async("DurableObjectState.set_many")
        self._set_many(
            snapshot_step_context(),
            "DBOS.objectState.setMany",
            values,
            serialization_type,
        )

    def clear(self, key: str) -> None:
        """Remove the value stored under key, if any."""
        check_async("DurableObjectState.clear")
        self._clear(snapshot_step_context(), key)

    def clear_all(self) -> None:
        """Remove every value of this object."""
        check_async("DurableObjectState.clear_all")
        self._clear_all(snapshot_step_context())

    def keys(self) -> List[str]:
        """Return the keys that are set, in sorted order."""
        check_async("DurableObjectState.keys")
        return self._keys(snapshot_step_context())

    async def get_async(self, key: str, default: Any = None) -> Any:
        """Async version of get."""
        ctx = await self._async_ctx()
        return await asyncio.to_thread(self._get, ctx, key, default)

    async def set_async(
        self,
        key: str,
        value: Any,
        *,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """Async version of set."""
        ctx = await self._async_ctx()
        await asyncio.to_thread(
            self._set_many,
            ctx,
            "DBOS.objectState.set",
            {key: value},
            serialization_type,
        )

    async def get_many_async(self, keys: Iterable[str]) -> Dict[str, Any]:
        """Async version of get_many."""
        ctx = await self._async_ctx()
        return await asyncio.to_thread(self._get_many, ctx, keys)

    async def set_many_async(
        self,
        values: Mapping[str, Any],
        *,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        """Async version of set_many."""
        ctx = await self._async_ctx()
        await asyncio.to_thread(
            self._set_many, ctx, "DBOS.objectState.setMany", values, serialization_type
        )

    async def clear_async(self, key: str) -> None:
        """Async version of clear."""
        ctx = await self._async_ctx()
        await asyncio.to_thread(self._clear, ctx, key)

    async def clear_all_async(self) -> None:
        """Async version of clear_all."""
        ctx = await self._async_ctx()
        await asyncio.to_thread(self._clear_all, ctx)

    async def keys_async(self) -> List[str]:
        """Async version of keys."""
        ctx = await self._async_ctx()
        return await asyncio.to_thread(self._keys, ctx)

    @staticmethod
    async def _async_ctx() -> Optional[DBOSContext]:
        # Snapshot on the event loop, so the operation's ID is reserved before the thread hop.
        from ._dbos import DBOS

        ctx = snapshot_step_context()
        await DBOS._configure_asyncio_thread_pool()
        return ctx

    def _get(self, ctx: Optional[DBOSContext], key: str, default: Any) -> Any:
        _check_key(key)
        values = self._read(ctx, "DBOS.objectState.get", [key])
        return values[key] if key in values else default

    def _get_many(
        self, ctx: Optional[DBOSContext], keys: Iterable[str]
    ) -> Dict[str, Any]:
        if isinstance(keys, (str, bytes)):
            raise DBOSException(
                "get_many takes an iterable of keys, not a single string; use get(key)"
            )
        key_list = list(keys)
        for key in key_list:
            _check_key(key)
        return self._read(ctx, "DBOS.objectState.getMany", key_list)

    def _keys(self, ctx: Optional[DBOSContext]) -> List[str]:
        from ._dbos import _get_dbos_instance

        sys_db = _get_dbos_instance()._sys_db
        if ctx is not None and ctx.is_workflow():
            function_name = "DBOS.objectState.keys"
            with EnterDBOSStepCtx({"name": function_name}, ctx) as step_ctx:
                return sys_db.get_object_state_keys_from_workflow(
                    step_ctx.workflow_id,
                    step_ctx.curr_step_function_id,
                    function_name,
                    self._object_name,
                    self._object_id,
                )
        return sys_db.get_object_state_keys(self._object_name, self._object_id)

    def _read(
        self, ctx: Optional[DBOSContext], function_name: str, keys: List[str]
    ) -> Dict[str, Any]:
        from ._dbos import _get_dbos_instance

        sys_db = _get_dbos_instance()._sys_db
        if ctx is not None and ctx.is_workflow():
            with EnterDBOSStepCtx({"name": function_name}, ctx) as step_ctx:
                return sys_db.get_object_state_from_workflow(
                    step_ctx.workflow_id,
                    step_ctx.curr_step_function_id,
                    function_name,
                    self._object_name,
                    self._object_id,
                    keys,
                )
        return sys_db.get_object_state(self._object_name, self._object_id, keys)

    def _set_many(
        self,
        ctx: Optional[DBOSContext],
        function_name: str,
        values: Mapping[str, Any],
        serialization_type: WorkflowSerializationFormat,
    ) -> None:
        for key in values:
            _check_key(key)
        self._write(
            ctx,
            function_name,
            values=dict(values),
            serialization_type=serialization_type,
        )

    def _clear(self, ctx: Optional[DBOSContext], key: str) -> None:
        _check_key(key)
        self._write(ctx, "DBOS.objectState.clear", clear_keys=[key])

    def _clear_all(self, ctx: Optional[DBOSContext]) -> None:
        self._write(ctx, "DBOS.objectState.clearAll", clear_all=True)

    def _write(
        self,
        ctx: Optional[DBOSContext],
        function_name: str,
        *,
        values: Optional[Dict[str, Any]] = None,
        clear_keys: Optional[List[str]] = None,
        clear_all: bool = False,
        serialization_type: WorkflowSerializationFormat = WorkflowSerializationFormat.DEFAULT,
    ) -> None:
        from ._dbos import _get_dbos_instance

        if (
            serialization_type is None
            or serialization_type == WorkflowSerializationFormat.DEFAULT
        ):
            serialization_type = self._serialization_type
        sys_db = _get_dbos_instance()._sys_db
        if ctx is not None and ctx.is_workflow():
            with EnterDBOSStepCtx({"name": function_name}, ctx) as step_ctx:
                sys_db.write_object_state_from_workflow(
                    step_ctx.workflow_id,
                    step_ctx.curr_step_function_id,
                    function_name,
                    self._object_name,
                    self._object_id,
                    values=values,
                    clear_keys=clear_keys,
                    clear_all=clear_all,
                    serialization_type=serialization_type,
                )
        else:
            # In a step the write is guarded by the step's ownership; outside any workflow it is a plain write.
            sys_db.write_object_state(
                self._object_name,
                self._object_id,
                values=values,
                clear_keys=clear_keys,
                clear_all=clear_all,
                serialization_type=serialization_type,
                owner_workflow_id=(
                    ctx.workflow_id if ctx is not None and ctx.is_step() else None
                ),
            )


def _check_key(key: Any) -> None:
    if not isinstance(key, str) or key == "":
        raise DBOSException("Durable object state keys must be non-empty strings")


class DurableObject:
    """Base class for durable objects: decorate a subclass with @DBOS.durable_object(name)
    and get instances with ref(object_id)."""

    _dbos_object_name: str
    _dbos_object_id: str
    _dbos_state: DurableObjectState

    def __new__(cls, *args: Any, **kwargs: Any) -> "DurableObject":
        raise DBOSException(
            f"{cls.__name__} is a durable object and cannot be constructed directly; "
            f"use {cls.__name__}.ref(object_id)"
        )

    def __init__(self) -> None:
        """Override to build live dependencies; object_name and object_id are already set."""

    @property
    def object_name(self) -> str:
        """The name given to @DBOS.durable_object."""
        return self._dbos_object_name

    @property
    def object_id(self) -> str:
        """This object's ID."""
        return self._dbos_object_id

    @property
    def state(self) -> DurableObjectState:
        """This object's key/value state."""
        return self._dbos_state

    @classmethod
    def ref(cls: Type[_DO], object_id: str) -> _DO:
        """Return the instance of this durable object with the given ID; reads no database."""
        info = _durable_object_info(cls)
        if info is None:
            raise DBOSException(
                f"{cls.__qualname__} must be decorated with @DBOS.durable_object(name) "
                "before it can be used"
            )
        if not isinstance(object_id, str) or object_id == "":
            raise DBOSException("A durable object ID must be a non-empty string")
        obj = object.__new__(cls)
        obj._dbos_object_name = info.object_name
        obj._dbos_object_id = object_id
        obj._dbos_state = DurableObjectState(
            info.object_name, object_id, object_serialization_type(cls)
        )
        cls.__init__(obj)
        return obj

    def __repr__(self) -> str:
        return f"{type(self).__name__}.ref({self._dbos_object_id!r})"

    # Refs to one object are interchangeable: copies, unpickled refs and rebuilt selves compare equal.
    def __eq__(self, other: object) -> bool:
        if not isinstance(other, DurableObject):
            return NotImplemented
        return (
            type(self) is type(other)
            and self._dbos_object_name == other._dbos_object_name
            and self._dbos_object_id == other._dbos_object_id
        )

    def __hash__(self) -> int:
        return hash((type(self), self._dbos_object_name, self._dbos_object_id))

    def __reduce__(self) -> Tuple[Any, Tuple[str]]:
        # Rebuilt from its ID, so __init__ runs again and live dependencies are never pickled.
        return (type(self).ref, (self._dbos_object_id,))

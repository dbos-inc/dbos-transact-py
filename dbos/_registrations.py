import inspect
from dataclasses import dataclass
from enum import Enum
from types import FunctionType
from typing import Any, Callable, List, Optional, Tuple, Type

from dbos._error import DBOSException, DBOSWorkflowFunctionNotFoundError
from dbos._serialization import WorkflowSerializationFormat

DEFAULT_MAX_RECOVERY_ATTEMPTS = 100


def get_dbos_func_name(f: Any) -> str:
    if hasattr(f, "dbos_function_name"):
        return str(getattr(f, "dbos_function_name"))
    raise DBOSWorkflowFunctionNotFoundError(
        "<NONE>", f"{f.__name__} is not a registered workflow function"
    )


def set_dbos_func_name(f: Any, name: str) -> None:
    setattr(f, "dbos_function_name", name)


@dataclass
class DBOSClassInfo:
    registered_name: str
    def_required_roles: Optional[List[str]] = None


# Attribute holding a durable object class's DurableObjectInfo, read from the class's own __dict__.
DURABLE_OBJECT_INFO_ATTR = "dbos_durable_object_info"
# The serialization format a durable object type sets for its workflows and state; inherited by subclasses.
DURABLE_OBJECT_SERIALIZATION_ATTR = "_dbos_serialization_type"

# Set on a class by @DBOS.dbos_class itself; @DBOS.default_required_roles also creates class info, but not this.
DBOS_CLASS_MARKER_ATTR = "dbos_class_decorated"


@dataclass
class DurableObjectInfo:
    object_name: str


class DBOSFuncType(Enum):
    Unknown = 0
    Bare = 1
    Static = 2
    Class = 3
    Instance = 4


ValidateArgsCallable = Callable[
    [Tuple[Any, ...], dict[str, Any]], Tuple[Tuple[Any, ...], dict[str, Any]]
]


@dataclass
class DBOSFuncInfo:
    class_info: Optional[DBOSClassInfo] = None
    func_type: DBOSFuncType = DBOSFuncType.Unknown
    required_roles: Optional[List[str]] = None
    max_recovery_attempts: Optional[int] = DEFAULT_MAX_RECOVERY_ATTEMPTS
    auto_upgrade: Optional[bool] = None
    serialization_type: Optional["WorkflowSerializationFormat"] = None
    validate_args: Optional[ValidateArgsCallable] = None
    # Set on the methods of a class decorated with @DBOS.durable_object.
    durable_object: Optional[DurableObjectInfo] = None


def get_or_create_class_info(
    cls: Type[Any], provided_name: Optional[str] = None
) -> DBOSClassInfo:
    if hasattr(cls, "dbos_class_decorator_info"):
        ci: DBOSClassInfo = getattr(cls, "dbos_class_decorator_info")
        return ci
    class_name = _class_fqn(cls)
    # Use the provided name instead of the class name if it is not None
    if provided_name is not None:
        class_name = provided_name
    ci = DBOSClassInfo(registered_name=class_name)
    setattr(cls, "dbos_class_decorator_info", ci)

    # Tell all DBOS functions about this
    for name, attribute in cls.__dict__.items():
        # Check if the attribute is a function or method
        if isinstance(attribute, (FunctionType, staticmethod, classmethod)):
            dbft = DBOSFuncType.Unknown
            if isinstance(attribute, staticmethod):
                attribute = attribute.__func__
                dbft = DBOSFuncType.Static
            elif isinstance(attribute, classmethod):
                attribute = attribute.__func__
                dbft = DBOSFuncType.Class
            elif isinstance(attribute, FunctionType):
                dbft = DBOSFuncType.Instance

            # Walk down the __wrapped__ chain
            wrapped = attribute
            while True:
                # Annotate based on the type
                if hasattr(wrapped, "dbos_func_decorator_info"):
                    fi: DBOSFuncInfo = getattr(wrapped, "dbos_func_decorator_info")
                    fi.class_info = ci
                    fi.func_type = dbft

                if not hasattr(wrapped, "__wrapped__"):
                    break
                wrapped = wrapped.__wrapped__

    return ci


def get_func_info(func: Callable[..., Any]) -> Optional[DBOSFuncInfo]:
    while True:
        if hasattr(func, "dbos_func_decorator_info"):
            fi: DBOSFuncInfo = getattr(func, "dbos_func_decorator_info")
            return fi
        if not hasattr(func, "__wrapped__"):
            break
        func = func.__wrapped__
    return None


def get_or_create_func_info(func: Callable[..., Any]) -> DBOSFuncInfo:
    fi = get_func_info(func)
    if fi is not None:
        return fi

    fi = DBOSFuncInfo()
    setattr(func, "dbos_func_decorator_info", fi)
    return fi


def set_func_info(func: Callable[..., Any], fi: DBOSFuncInfo) -> None:
    setattr(func, "dbos_func_decorator_info", fi)


def get_class_info(cls: Type[Any]) -> Optional[DBOSClassInfo]:
    if hasattr(cls, "dbos_class_decorator_info"):
        ci: DBOSClassInfo = getattr(cls, "dbos_class_decorator_info")
        return ci
    return None


def get_class_info_for_func(fi: Optional[DBOSFuncInfo]) -> Optional[DBOSClassInfo]:
    if fi and fi.class_info:
        return fi.class_info

    # Bare function or function on something else
    return None


def get_object_identity(
    fi: Optional[DBOSFuncInfo], args: Tuple[Any, ...]
) -> Tuple[Optional[str], Optional[str]]:
    """The (object_name, object_id) a durable object method runs on, or (None, None)."""
    if fi is None or fi.durable_object is None:
        return None, None
    target = args[0] if len(args) > 0 else None
    object_name = getattr(target, "_dbos_object_name", None)
    object_id = getattr(target, "_dbos_object_id", None)
    if not isinstance(object_name, str) or not isinstance(object_id, str):
        raise DBOSException(
            f"Durable object method of '{fi.durable_object.object_name}' must be called on an "
            "instance obtained with ref(object_id)"
        )
    return object_name, object_id


def object_class(fi: Optional["DBOSFuncInfo"], args: Tuple[Any, ...]) -> Optional[type]:
    """The durable object type a method call runs on, or None if it runs on no object."""
    if fi is None or fi.durable_object is None or len(args) == 0:
        return None
    return type(args[0])


def workflow_serialization_type(
    fi: Optional["DBOSFuncInfo"], object_cls: Optional[type]
) -> WorkflowSerializationFormat:
    """The method's own format, else that of the durable object type it runs on, else the default."""
    own = fi.serialization_type if fi is not None else None
    if own is not None and own != WorkflowSerializationFormat.DEFAULT:
        return own
    if object_cls is not None:
        return object_serialization_type(object_cls)
    return WorkflowSerializationFormat.DEFAULT


def object_serialization_type(object_cls: type) -> WorkflowSerializationFormat:
    """The format set on a durable object type or its nearest registered base, else the default."""
    flag = getattr(object_cls, DURABLE_OBJECT_SERIALIZATION_ATTR, None)
    return WorkflowSerializationFormat.DEFAULT if flag is None else flag


def get_config_name(
    fi: Optional[DBOSFuncInfo], func: Callable[..., Any], args: Tuple[Any, ...]
) -> Optional[str]:
    if fi is not None and fi.durable_object is not None:
        return None
    if fi and fi.func_type != DBOSFuncType.Unknown and len(args) > 0:
        if fi.func_type == DBOSFuncType.Instance:
            first_arg = args[0]
            if hasattr(first_arg, "config_name"):
                iname: str = getattr(first_arg, "config_name")
                return str(iname)
            else:
                raise Exception(
                    "Function target appears to be a class instance, but does not have `config_name` set"
                )
        return None

    # Check for improperly-registered functions
    if len(args) > 0:
        first_arg = args[0]
        if isinstance(first_arg, type):
            raise Exception(
                "Function target appears to be a class, but is not properly registered"
            )
        else:
            # Check if the function signature has "self" as the first parameter name
            #   This is not 100% reliable but it is better than nothing for detecting footguns
            sig = inspect.signature(func)
            parameters = list(sig.parameters.values())
            if parameters and parameters[0].name == "self":
                raise Exception(
                    "Function target appears to be a class instance, but is not properly registered"
                )

    # Bare function or function on something else
    return None


def _class_fqn(cls: type) -> str:
    """Returns the registered name of the given class. If the class name was not overridden at registration time, it returns the qualified name of the class."""
    ci = get_class_info(cls)
    if ci is not None:
        return ci.registered_name
    return cls.__qualname__


def get_dbos_class_name(
    fi: Optional[DBOSFuncInfo], func: Callable[..., Any], args: Tuple[Any, ...]
) -> Optional[str]:
    if fi is not None and fi.durable_object is not None:
        return None
    if fi and fi.func_type != DBOSFuncType.Unknown and len(args) > 0:
        if fi.func_type == DBOSFuncType.Instance:
            first_arg = args[0]
            return _class_fqn(first_arg.__class__)
        if fi.func_type == DBOSFuncType.Class:
            first_arg = args[0]
            return _class_fqn(first_arg)
        return None

    # Check for improperly-registered functions
    if len(args) > 0:
        first_arg = args[0]
        if isinstance(first_arg, type):
            raise Exception(
                "Function target appears to be a class, but is not properly registered"
            )
        else:
            # Check if the function signature has "self" as the first parameter name
            #   This is not 100% reliable but it is better than nothing for detecting footguns
            sig = inspect.signature(func)
            parameters = list(sig.parameters.values())
            if parameters and parameters[0].name == "self":
                raise Exception(
                    "Function target appears to be a class instance, but is not properly registered"
                )

    # Bare function or function on something else
    return None

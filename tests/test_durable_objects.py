import asyncio
import copy
import json
import pickle
import threading
import uuid
from datetime import datetime
from typing import Any, Dict, List

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.exc import DBAPIError

from dbos import (
    DBOS,
    DBOSClient,
    DBOSConfig,
    DBOSConfiguredInstance,
    Debouncer,
    DurableObject,
    Serializer,
    SetEnqueueOptions,
    SetWorkflowID,
    WorkflowHandle,
    WorkflowSerializationFormat,
)
from dbos._error import DBOSException
from dbos._registrations import get_func_info
from dbos._schemas.system_database import SystemSchema
from dbos._serialization import DBOSDefaultSerializer
from tests.conftest import (
    explain_with_index_scans_only,
    reexecute_workflow_by_id,
    retry_until_success,
    using_sharding,
    using_sqlite,
)

# Durable objects are refused on sharded system databases; the enterprise sharding tests cover that.
pytestmark = pytest.mark.skipif(
    using_sharding(), reason="durable objects are refused on sharded system databases"
)


# Module-level, as pickle finds a class by its import path.
class PickledPeer(DurableObject):
    def __init__(self) -> None:
        self.client = object()  # a live dependency: rebuilt by __init__, never pickled


# Registered at import, so skipped when sharded: a sharded launch refuses any registered durable object.
if not using_sharding():
    DBOS.durable_object("PickledPeer")(PickledPeer)


def test_refs_pickle_and_copy(dbos: DBOS) -> None:
    peer = PickledPeer.ref("p")
    for clone in (
        pickle.loads(pickle.dumps(peer)),
        copy.copy(peer),
        copy.deepcopy(peer),
    ):
        assert type(clone) is PickledPeer
        assert (clone.object_name, clone.object_id) == ("PickledPeer", "p")
        assert clone.client is not peer.client
        # A copy is the same object, though its live dependencies are rebuilt.
        assert clone == peer and hash(clone) == hash(peer)
    assert len({peer, PickledPeer.ref("p"), copy.copy(peer)}) == 1
    assert peer != PickledPeer.ref("q")

    @DBOS.durable_object("Sender")
    class Sender(DurableObject):
        @DBOS.workflow()
        def send(self, to: PickledPeer) -> PickledPeer:
            echoed = self.echo(to)  # a ref as a step's result
            self.state.set("peer", echoed)  # and as a state value
            stored: PickledPeer = self.state.get("peer")
            stored.state.set("from", self.object_id)
            return stored  # and as a workflow's result

        @DBOS.step()
        def echo(self, ref: PickledPeer) -> PickledPeer:
            return ref

    # A ref as an argument, deserialized when the workflow is dequeued.
    queue = DBOS.register_queue("pickled_queue")
    handle = queue.enqueue(Sender.ref("s").send, peer)
    result = handle.get_result()
    assert type(result) is PickledPeer and result.object_id == "p"
    assert peer.state.get("from") == "s"

    # Recovery deserializes the inputs again and replays the recorded step and read.
    replayed = reexecute_workflow_by_id(dbos, handle.workflow_id).get_result()
    assert type(replayed) is PickledPeer and replayed.object_id == "p"
    assert replayed == result == peer
    # Another object type is never equal, even under the same ID.
    assert Sender.ref("p") != peer


def test_object_workflow_runs_on_its_object(dbos: DBOS) -> None:
    built: List[str] = []

    @DBOS.durable_object("Counter")
    class CounterImpl(DurableObject):
        def __init__(self) -> None:
            built.append(self.object_id)

        @DBOS.workflow()
        def increment(self, by: int) -> int:
            value: int = self.state.get("count", default=0) + by
            self.state.set("count", value)
            return value

        @DBOS.workflow(name="counter-read")
        def read(self) -> int:
            return int(self.state.get("count", default=0))

    a = CounterImpl.ref("a")
    assert (a.object_name, a.object_id) == ("Counter", "a")
    assert built == ["a"]

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert a.increment(2) == 2
    assert a.increment(3) == 5
    assert CounterImpl.ref("b").increment(7) == 7
    assert a.read() == 5
    assert a.state.get("count") == 5

    status = DBOS.retrieve_workflow(wfid).get_status()
    # Named by qualname, like every workflow, unless name= says otherwise.
    assert status.name == CounterImpl.increment.__qualname__
    assert (status.object_name, status.object_id) == ("Counter", "a")
    assert status.class_name is None and status.config_name is None
    # self is rebuilt from the row, never serialized into the inputs.
    assert status.input is not None and status.input["args"] == (2,)
    assert DBOS.retrieve_workflow(wfid).get_result() == 2

    names = dbos._registry.workflow_info_map
    assert CounterImpl.increment.__qualname__ in names and "counter-read" in names


def test_state_operations(dbos: DBOS) -> None:
    @DBOS.durable_object("Store")
    class Store(DurableObject):
        @DBOS.workflow()
        def write(self) -> Dict[str, Any]:
            self.state.set_many({"a": 1, "b": [1, 2]})
            self.state.set(
                "p", {"x": 1}, serialization_type=WorkflowSerializationFormat.PORTABLE
            )
            self.state.clear("b")
            self.save_from_step()
            return self.state.get_many(["a", "b", "p", "s", "missing"])

        @DBOS.step()
        def save_from_step(self) -> None:
            self.state.set("s", "from-step")

        @DBOS.workflow()
        def wipe(self) -> List[str]:
            self.state.clear_all()
            return self.state.keys()

    store = Store.ref("one")
    assert store.write() == {"a": 1, "p": {"x": 1}, "s": "from-step"}
    assert store.state.keys() == ["a", "p", "s"]
    assert store.state.get("missing", default="d") == "d"

    # Outside any workflow, plain reads and writes.
    store.state.set("outside", 3)
    assert store.state.get("outside") == 3
    assert Store.ref("two").state.keys() == []

    with dbos._sys_db.engine.begin() as c:
        row = c.execute(
            sa.select(SystemSchema.durable_object_state.c.serialization).where(
                SystemSchema.durable_object_state.c.key == "p"
            )
        ).one()
    assert row[0] == "portable_json"

    assert store.wipe() == []
    assert store.state.get_many(["a", "outside"]) == {}

    with pytest.raises(DBOSException):
        store.state.set("", 1)
    # A bare string is one key, not a list of characters.
    with pytest.raises(DBOSException, match="not a single string"):
        store.state.get_many("ab")
    # Keys sort in Python's order on every database, whatever its collation.
    ordered = Store.ref("ordered")
    ordered.state.set_many({"a": 1, "B": 2, "_": 3})
    assert ordered.state.keys() == ["B", "_", "a"]


def test_replay_returns_recorded_reads(dbos: DBOS) -> None:
    @DBOS.durable_object("Replayed")
    class Replayed(DurableObject):
        @DBOS.workflow()
        def bump(self) -> int:
            value: int = self.state.get("n", default=0) + 1
            self.state.set("n", value)
            return value

    obj = Replayed.ref("r")
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert obj.bump() == 1
    obj.state.set("n", 100)

    # A replay reads the recorded value and skips the recorded write.
    assert reexecute_workflow_by_id(dbos, wfid).get_result() == 1
    assert obj.state.get("n") == 100

    # Each state call is one recorded step.
    steps = DBOS.list_workflow_steps(wfid)
    assert [s["function_name"] for s in steps] == [
        "DBOS.objectState.get",
        "DBOS.objectState.set",
    ]


def test_enqueued_workflow_rebuilds_its_object(dbos: DBOS) -> None:
    seen: List[str] = []

    @DBOS.durable_object("Greeter")
    class Greeter(DurableObject):
        @DBOS.workflow()
        def greet(self, name: str) -> str:
            seen.append(self.object_id)
            return f"{self.object_id} greets {name}"

    queue = DBOS.register_queue("greeter_queue")
    greeter = Greeter.ref("g1")
    handle = queue.enqueue(greeter.greet, "ann")
    assert handle.get_result() == "g1 greets ann"
    handle = DBOS.enqueue_workflow("greeter_queue", greeter.greet, "bob")
    assert handle.get_result() == "g1 greets bob"
    assert DBOS.start_workflow(greeter.greet, "cy").get_result() == "g1 greets cy"
    assert seen == ["g1", "g1", "g1"]


def test_object_rebuild_failure_fails_the_workflow(dbos: DBOS) -> None:
    failing = {"on": False}

    @DBOS.durable_object("Flaky")
    class Flaky(DurableObject):
        def __init__(self) -> None:
            if failing["on"]:
                raise ConnectionError("dependency unavailable")

        @DBOS.workflow()
        def handle(self, x: int) -> int:
            return x

    mailbox = DBOS.register_queue("flaky_mailbox", partition_concurrency=1)
    flaky = Flaky.ref("a")

    # The rebuild at dequeue fails: the workflow fails with the error instead of staying PENDING.
    failing["on"] = True
    with SetEnqueueOptions(queue_partition_key="a"):
        first = mailbox.enqueue(flaky.handle, 1)
    with pytest.raises(ConnectionError, match="dependency unavailable"):
        first.get_result()
    assert first.get_status().status == "ERROR"

    # The object's partition is free again, and a fork re-runs the failed call.
    failing["on"] = False
    with SetEnqueueOptions(queue_partition_key="a"):
        second = mailbox.enqueue(flaky.handle, 2)
    assert second.get_result() == 2
    assert DBOS.fork_workflow(first.workflow_id, 0).get_result() == 1


def test_object_init_runs_off_the_dispatcher(dbos: DBOS) -> None:
    blocking = {"on": False}
    building, release, fast_ran = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )

    @DBOS.durable_object("SlowInit")
    class SlowInit(DurableObject):
        def __init__(self) -> None:
            if blocking["on"] and self.object_id == "slow":
                building.set()
                release.wait(10)

        @DBOS.workflow()
        def handle(self) -> str:
            if self.object_id == "fast":
                fast_ran.set()
            return self.object_id

    mailbox = DBOS.register_queue("slow_init_mailbox", partition_concurrency=1)
    slow, fast = SlowInit.ref("slow"), SlowInit.ref("fast")
    blocking["on"] = True

    # While one object's __init__ is stuck, another object on the same queue still starts.
    with SetEnqueueOptions(queue_partition_key="slow"):
        slow_handle = mailbox.enqueue(slow.handle)
    assert building.wait(10)
    with SetEnqueueOptions(queue_partition_key="fast"):
        fast_handle = mailbox.enqueue(fast.handle)
    assert fast_ran.wait(10)
    release.set()
    assert (slow_handle.get_result(), fast_handle.get_result()) == ("slow", "fast")


def test_object_under_construction_holds_one_worker_slot(dbos: DBOS) -> None:
    blocking = {"on": False}
    building, release = threading.Semaphore(0), threading.Event()

    @DBOS.durable_object("SlotCounted")
    class SlotCounted(DurableObject):
        def __init__(self) -> None:
            if blocking["on"]:
                building.release()
                release.wait(30)

        @DBOS.workflow()
        def handle(self) -> str:
            return self.object_id

    DBOS.register_queue("slot_counted", worker_concurrency=2, polling_interval_sec=0.05)
    objects = [SlotCounted.ref("a"), SlotCounted.ref("b")]
    blocking["on"] = True
    try:
        # The first must not take both slots while its __init__ runs.
        handles = []
        for obj in objects:
            handles.append(DBOS.enqueue_workflow("slot_counted", obj.handle))
            assert building.acquire(timeout=10)
        assert dbos._active_workflows_set.count_for_queue("slot_counted") == 2
    finally:
        release.set()
    assert [handle.get_result() for handle in handles] == ["a", "b"]

    # A result can be read before its execution releases the slot.
    def drained() -> None:
        assert dbos._active_workflows_set.count_for_queue("slot_counted") == 0

    retry_until_success(drained, interval=0.05, max_attempts=200)


@pytest.mark.asyncio
async def test_dequeued_object_is_built_on_its_workflows_loop(dbos: DBOS) -> None:
    @DBOS.durable_object("LoopBound")
    class LoopBound(DurableObject):
        def __init__(self) -> None:
            try:
                self.loop: Any = asyncio.get_running_loop()
            except RuntimeError:
                self.loop = None

        @DBOS.workflow()
        async def same_loop(self) -> bool:
            return self.loop is asyncio.get_running_loop()

    mailbox = await DBOS.register_queue_async(
        "loop_bound_mailbox", partition_concurrency=1
    )
    # Clients an object builds in __init__ belong to the loop its methods run on.
    with SetEnqueueOptions(queue_partition_key="l"):
        handle = await mailbox.enqueue_async(LoopBound.ref("l").same_loop)
    assert await handle.get_result() is True


@pytest.mark.asyncio
async def test_async_object_workflow(dbos: DBOS) -> None:
    @DBOS.durable_object("AsyncCounter")
    class AsyncCounter(DurableObject):
        @DBOS.workflow()
        async def increment(self) -> int:
            value: int = await self.state.get_async("n", default=0) + 1
            await self.state.set_many_async({"n": value, "touched": True})
            return value

    obj = AsyncCounter.ref("x")
    assert await obj.increment() == 1
    assert await obj.increment() == 2
    assert await obj.state.get_many_async(["n", "touched"]) == {
        "n": 2,
        "touched": True,
    }
    assert await obj.state.keys_async() == ["n", "touched"]
    await obj.state.clear_all_async()
    assert await obj.state.keys_async() == []


def test_partitioned_queue_runs_one_workflow_per_object(dbos: DBOS) -> None:
    started: Dict[str, threading.Event] = {
        k: threading.Event() for k in ["a1", "a2", "b1"]
    }
    release = threading.Event()

    @DBOS.durable_object("Agent")
    class Agent(DurableObject):
        @DBOS.workflow()
        def on_message(self, tag: str) -> str:
            started[tag].set()
            release.wait()
            return tag

    mailbox = DBOS.register_queue("agent_mailbox", partition_concurrency=1)
    a, b = Agent.ref("a"), Agent.ref("b")
    handles = []
    for obj, tag in [(a, "a1"), (a, "a2"), (b, "b1")]:
        with SetEnqueueOptions(queue_partition_key=obj.object_id):
            handles.append(mailbox.enqueue(obj.on_message, tag))

    # The other object's workflow runs alongside, but a's second waits for its first.
    assert started["a1"].wait(10) and started["b1"].wait(10)
    assert handles[1].get_status().status == "ENQUEUED"
    release.set()
    assert [h.get_result() for h in handles] == ["a1", "a2", "b1"]


def test_registration_rules(dbos: DBOS) -> None:
    class Undecorated(DurableObject):
        pass

    with pytest.raises(DBOSException, match="must be decorated"):
        Undecorated.ref("x")

    @DBOS.durable_object("Rules")
    class Rules(DurableObject):
        @DBOS.workflow()
        def run(self) -> str:
            return self.object_id

    with pytest.raises(DBOSException, match="cannot be constructed directly"):
        Rules()
    with pytest.raises(DBOSException, match="non-empty string"):
        Rules.ref("")
    with pytest.raises(DBOSException, match="ref\\(object_id\\)"):
        Rules.run(object())  # type: ignore[arg-type]

    with pytest.raises(DBOSException, match="Duplicate registration"):

        @DBOS.durable_object("Rules")
        class RulesAgain(DurableObject):
            pass

    with pytest.raises(DBOSException, match="DurableObject subclass"):
        DBOS.durable_object("NotAnObject")(object)

    with pytest.raises(DBOSException, match="DBOSConfiguredInstance"):

        @DBOS.durable_object("Configured")
        class Configured(DurableObject, DBOSConfiguredInstance):
            pass

    # dbos_class is refused whichever decorator is applied first.
    with pytest.raises(DBOSException, match="dbos_class"):

        @DBOS.durable_object("Both")
        @DBOS.dbos_class()
        class Both(DurableObject):
            pass

    with pytest.raises(DBOSException, match="dbos_class"):

        @DBOS.dbos_class()
        @DBOS.durable_object("BothReversed")
        class BothReversed(DurableObject):
            pass

    # default_required_roles is allowed in either order.
    @DBOS.durable_object("RolesInner")
    @DBOS.default_required_roles(["admin"])
    class RolesInner(DurableObject):
        @DBOS.workflow()
        def run(self) -> None:
            pass

    @DBOS.default_required_roles(["admin"])
    @DBOS.durable_object("RolesOuter")
    class RolesOuter(DurableObject):
        @DBOS.workflow()
        def run(self) -> None:
            pass

    # Static and class-method workflows are refused; such steps need no object and are allowed.
    with pytest.raises(DBOSException, match="instance method to be a workflow"):

        @DBOS.durable_object("WithClassMethod")
        class WithClassMethod(DurableObject):
            @classmethod
            @DBOS.workflow()
            def shared(cls) -> None:
                pass

    with pytest.raises(DBOSException, match="instance method to be a workflow"):

        @DBOS.durable_object("WithStaticMethod")
        class WithStaticMethod(DurableObject):
            @staticmethod
            @DBOS.workflow()
            def shared() -> None:
                pass

    @DBOS.durable_object("WithHelperSteps")
    class WithHelperSteps(DurableObject):
        @staticmethod
        @DBOS.step()
        def double(x: int) -> int:
            return 2 * x

        @classmethod
        @DBOS.step()
        def label(cls, x: int) -> str:
            return f"{cls.__name__}:{x}"

        @DBOS.workflow()
        def run(self, x: int) -> str:
            return f"{self.label(self.double(x))}@{self.object_id}"

    handle = DBOS.start_workflow(WithHelperSteps.ref("h").run, 3)
    assert handle.get_result() == "WithHelperSteps:6@h"
    # Both ran as recorded steps of the object's workflow.
    assert len(DBOS.list_workflow_steps(handle.workflow_id)) == 2

    # A durable object and a dbos_class may share a name: separate namespaces.
    @DBOS.dbos_class("Rules")
    class SameNameClass:
        @staticmethod
        @DBOS.workflow(name="same-name-class-static")
        def run() -> None:
            pass


def test_inherited_workflows_need_a_decorated_base(dbos: DBOS) -> None:
    class UndecoratedBase(DurableObject):
        @DBOS.workflow()
        def run(self) -> str:
            return self.object_id

    # Its workflow would run without its object, so the subclass is refused.
    with pytest.raises(DBOSException, match="decorate .*UndecoratedBase with"):

        @DBOS.durable_object("FromUndecorated")
        class FromUndecorated(UndecoratedBase):
            pass

    # A static or class-method workflow on an undecorated base is refused like one on the class itself.
    class StaticBase(DurableObject):
        @staticmethod
        @DBOS.workflow()
        def shared() -> None:
            pass

    with pytest.raises(DBOSException, match="StaticBase.shared, which must be"):

        @DBOS.durable_object("FromStaticBase")
        class FromStaticBase(StaticBase):
            pass

    # A refused class leaves none of its methods marked as object methods.
    class Refused(DurableObject):
        @DBOS.workflow()
        def run(self) -> None:
            pass

        @staticmethod
        @DBOS.workflow()
        def shared() -> None:
            pass

    with pytest.raises(DBOSException, match="instance method to be a workflow"):
        DBOS.durable_object("Refused")(Refused)
    run_info = get_func_info(Refused.run)
    assert run_info is not None and run_info.durable_object is None

    # Steps need no object, so an undecorated base may define them.
    class StepsOnly(DurableObject):
        @DBOS.step()
        def helper(self) -> str:
            return self.object_id

    @DBOS.durable_object("AgentBase")
    class AgentBase(StepsOnly):
        @DBOS.workflow()
        def on_message(self, text: str) -> str:
            return f"{self.object_id}:{self.helper()}:{text}"

    @DBOS.durable_object("SupportAgent")
    class SupportAgent(AgentBase):
        pass

    # A decorated base's workflow runs on, and is recorded and recovered as, the subclass.
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert SupportAgent.ref("c").on_message("hi") == "c:c:hi"
    status = DBOS.retrieve_workflow(wfid).get_status()
    assert (status.object_name, status.object_id) == ("SupportAgent", "c")
    assert reexecute_workflow_by_id(dbos, wfid).get_result() == "c:c:hi"


def test_workflow_id_reuse_on_another_object_conflicts(dbos: DBOS) -> None:
    @DBOS.durable_object("Conflicting")
    class Conflicting(DurableObject):
        @DBOS.workflow()
        def run(self) -> str:
            return self.object_id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert Conflicting.ref("one").run() == "one"
    with pytest.raises(Exception, match="different durable object"):
        with SetWorkflowID(wfid):
            Conflicting.ref("two").run()


def test_client_enqueue_and_list_filters(dbos: DBOS, client: DBOSClient) -> None:
    @DBOS.durable_object("Inbox")
    class Inbox(DurableObject):
        @DBOS.workflow(name="Inbox.receive")
        def receive(self, text: str) -> str:
            self.state.set("last", text)
            return f"{self.object_id}:{text}"

    @DBOS.durable_object("Outbox")
    class Outbox(DurableObject):
        @DBOS.workflow()
        def send(self) -> None:
            return None

    DBOS.register_queue("inbox_queue")
    handle: WorkflowHandle[str] = client.enqueue(
        {
            "queue_name": "inbox_queue",
            "workflow_name": "Inbox.receive",
            "object_name": "Inbox",
            "object_id": "i1",
        },
        "hello",
    )
    assert handle.get_result() == "i1:hello"
    assert Inbox.ref("i1").state.get("last") == "hello"
    Inbox.ref("i2").receive("other")

    for bad in [
        {"object_name": "Inbox"},
        {"object_name": "Inbox", "object_id": "i1", "class_name": "C"},
        {"object_name": "Inbox", "object_id": ""},
    ]:
        with pytest.raises(DBOSException):
            client.enqueue(
                {"queue_name": "inbox_queue", "workflow_name": "Inbox.receive", **bad},  # type: ignore[typeddict-item]
                "x",
            )

    one = DBOS.list_workflows(object_name="Inbox", object_id="i1")
    assert [w.workflow_id for w in one] == [handle.workflow_id]
    assert len(DBOS.list_workflows(object_name="Inbox")) == 2
    assert len(client.list_workflows(object_name="Inbox", object_id="i2")) == 1
    # An object ID alone matches objects of every type.
    Outbox.ref("i1").send()
    by_id = DBOS.list_workflows(object_id="i1")
    assert [w.object_name for w in by_id] == ["Inbox", "Outbox"]
    assert len(client.list_workflows(object_id=["i1", "i2"])) == 3
    # An empty list filters nothing.
    assert len(DBOS.list_workflows(object_name=[], object_id="i1")) == 2
    assert len(DBOS.list_workflows(object_name="Inbox", object_id=[])) == 2


def test_listing_by_object_id_uses_its_index(dbos: DBOS) -> None:
    captured: List[Any] = []

    def capture(_c: Any, _cur: Any, statement: str, parameters: Any, *_: Any) -> None:
        if "object_id IN" in statement:
            captured.append((statement, parameters))

    event.listen(dbos._sys_db.engine, "before_cursor_execute", capture)
    try:
        DBOS.list_workflows(object_id="i1", load_input=False, load_output=False)
    finally:
        event.remove(dbos._sys_db.engine, "before_cursor_execute", capture)
    ((statement, parameters),) = captured

    rows = [
        {
            "workflow_uuid": f"obj-{i}",
            "status": "SUCCESS",
            "name": "Inbox.receive",
            "created_at": i,
            "updated_at": i,
            "priority": 0,
            "application_name": dbos._sys_db.app_name,
            "object_name": "Inbox" if i % 2 else None,
            "object_id": f"id-{i}" if i % 2 else None,
        }
        for i in range(2000)
    ]
    with dbos._sys_db.engine.begin() as conn:
        conn.execute(sa.insert(dbos._sys_db.tables.workflow_status), rows)
    if using_sqlite():
        with dbos._sys_db.engine.begin() as conn:
            conn.exec_driver_sql("ANALYZE")
            plan = conn.exec_driver_sql(f"EXPLAIN QUERY PLAN {statement}", parameters)
            details = [str(row[-1]) for row in plan.fetchall()]
    else:
        details = explain_with_index_scans_only(
            dbos, "workflow_status", statement, parameters
        )
    assert any("idx_workflow_status_object_id" in d for d in details), details


def test_native_state_read_replays_under_custom_serializer(
    config: DBOSConfig, cleanup_test_databases: None
) -> None:
    # A JSON app serializer can't encode the datetime a natively stored value decodes to.
    class JsonSerializer(Serializer):
        def serialize(self, data: Any) -> str:
            return json.dumps(data)

        def deserialize(self, serialized_data: str) -> Any:
            return json.loads(serialized_data)

        def name(self) -> str:
            return "custom_json"

    DBOS.destroy(destroy_registry=True)
    config["serializer"] = JsonSerializer()
    dbos = DBOS(config=config)
    stamp = datetime(2026, 1, 1, 12, 30)
    portable = WorkflowSerializationFormat.PORTABLE

    @DBOS.durable_object("Stamp", serialization_type=WorkflowSerializationFormat.NATIVE)
    class Stamp(DurableObject):
        @DBOS.workflow()
        def read(self) -> List[Any]:
            self.state.set("when", stamp)
            self.state.set("label", "plain", serialization_type=portable)
            # Compared here, as the app's serializer can't return a datetime to the caller.
            return [
                self.state.get("when") == stamp,
                self.state.get_many(["when", "label"])
                == {"when": stamp, "label": "plain"},
                self.state.get("label"),
            ]

    DBOS.launch()
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        first = DBOS.start_workflow(Stamp.ref("s").read).get_result()
    assert first == [True, True, "plain"]
    assert reexecute_workflow_by_id(dbos, wfid).get_result() == first

    # A read holding a native value is checkpointed natively; one without stays in the app's format.
    ops = SystemSchema.operation_outputs
    with dbos._sys_db.engine.connect() as c:
        formats = c.execute(
            sa.select(ops.c.function_name, ops.c.serialization)
            .where(ops.c.workflow_uuid == wfid)
            .order_by(ops.c.function_id)
        ).fetchall()
    reads = [ser for name, ser in formats if name.startswith("DBOS.objectState.get")]
    native = DBOSDefaultSerializer.name()
    assert reads == [native, native, "custom_json"]


def test_object_serialization_flag(dbos: DBOS) -> None:
    portable = WorkflowSerializationFormat.PORTABLE
    native = WorkflowSerializationFormat.NATIVE

    @DBOS.durable_object("PortableBox", serialization_type=portable)
    class PortableBox(DurableObject):
        @DBOS.workflow()
        def put(self, value: int) -> int:
            self.state.set("v", value)
            self.state.set("n", value, serialization_type=native)
            return value

        @DBOS.workflow(serialization_type=native)
        def put_native(self, value: int) -> int:
            return value

    # A subclass inherits its registered base's format unless it sets its own.
    @DBOS.durable_object("PortableChild")
    class PortableChild(PortableBox):
        pass

    @DBOS.durable_object("NativeChild", serialization_type=native)
    class NativeChild(PortableBox):
        pass

    queue = DBOS.register_queue("serialization_flag_queue")
    assert PortableBox.ref("direct").put(1) == 1
    assert DBOS.start_workflow(PortableBox.ref("started").put, 2).get_result() == 2
    assert queue.enqueue(PortableBox.ref("queued").put, 3).get_result() == 3
    assert PortableBox.ref("own-flag").put_native(4) == 4
    assert PortableChild.ref("child").put(5) == 5
    assert NativeChild.ref("native-child").put(6) == 6
    debouncer = Debouncer.create(PortableBox.put, queue=queue)
    assert (
        debouncer.debounce("k", 0.1, PortableBox.ref("debounced"), 7).get_result() == 7
    )
    # Outside a workflow too, a write takes the object's format.
    PortableBox.ref("outside").state.set("v", 8)

    ws, st = SystemSchema.workflow_status, SystemSchema.durable_object_state
    with dbos._sys_db.engine.begin() as c:
        workflows = {
            row[0]: row[1]
            for row in c.execute(
                sa.select(ws.c.object_id, ws.c.serialization).where(
                    ws.c.object_name.in_(
                        ["PortableBox", "PortableChild", "NativeChild"]
                    )
                )
            )
        }
        state = {
            (row[0], row[1]): row[2]
            for row in c.execute(
                sa.select(st.c.object_id, st.c.key, st.c.serialization)
            )
        }
    native_name = DBOSDefaultSerializer.name()
    assert workflows == {
        "direct": "portable_json",
        "started": "portable_json",
        "queued": "portable_json",
        "own-flag": native_name,
        "child": "portable_json",
        "native-child": native_name,
        "debounced": "portable_json",
    }
    assert state[("direct", "v")] == "portable_json"
    assert state[("direct", "n")] == native_name
    assert state[("child", "v")] == "portable_json"
    assert state[("native-child", "v")] == native_name
    assert state[("outside", "v")] == "portable_json"
    assert PortableBox.ref("direct").state.get("v") == 1

    # A portable object's state can't hold a ref.
    with pytest.raises(TypeError):
        PortableBox.ref("refs").state.set("peer", PortableBox.ref("direct"))

    with pytest.raises(DBOSException, match="invalid serialization_type"):

        @DBOS.durable_object("BadFlag", serialization_type="xml")  # type: ignore[arg-type]
        class BadFlag(DurableObject):
            pass


def test_fork_keeps_the_object(dbos: DBOS) -> None:
    @DBOS.durable_object("Forked")
    class Forked(DurableObject):
        @DBOS.workflow()
        def run(self) -> str:
            self.step()
            return self.object_id

        @DBOS.step()
        def step(self) -> None:
            pass

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        Forked.ref("f").run()
    forked = DBOS.fork_workflow(wfid, 2)
    assert forked.get_result() == "f"
    status = forked.get_status()
    assert (status.object_name, status.object_id) == ("Forked", "f")


def test_schedule_targets_an_object(dbos: DBOS) -> None:
    @DBOS.durable_object("Ticker")
    class Ticker(DurableObject):
        @DBOS.workflow()
        def tick(self, scheduled_at: datetime, context: Any) -> None:
            self.state.set("context", context)

    DBOS.register_queue("ticker_queue", partition_concurrency=1)
    ticker = Ticker.ref("t1")

    with pytest.raises(DBOSException, match="must be scheduled on an object"):
        DBOS.create_schedule(
            schedule_name="unbound",
            workflow_fn=Ticker.tick,  # type: ignore[arg-type]
            schedule="* * * * * *",
        )
    with pytest.raises(DBOSException, match="needs a queue_partition_key"):
        DBOS.create_schedule(
            schedule_name="no-key",
            workflow_fn=ticker.tick,
            schedule="* * * * * *",
            queue_name="ticker_queue",
        )
    with pytest.raises(DBOSException, match="requires a queue_name"):
        DBOS.create_schedule(
            schedule_name="no-queue",
            workflow_fn=ticker.tick,
            schedule="* * * * * *",
            queue_partition_key="t1",
        )

    DBOS.create_schedule(
        schedule_name="ticker-t1",
        workflow_fn=ticker.tick,
        schedule="* * * * * *",
        context="ctx",
        queue_name="ticker_queue",
        queue_partition_key=ticker.object_id,
    )
    sched = DBOS.get_schedule("ticker-t1")
    assert sched is not None
    assert (sched["object_name"], sched["object_id"], sched["queue_partition_key"]) == (
        "Ticker",
        "t1",
        "t1",
    )

    def fired() -> None:
        assert ticker.state.get("context") == "ctx"

    retry_until_success(fired)
    runs = DBOS.list_workflows(object_name="Ticker", object_id="t1")
    assert runs and all(w.queue_partition_key == "t1" for w in runs)
    DBOS.delete_schedule("ticker-t1")


@pytest.mark.asyncio
async def test_async_client_schedules_an_object(dbos: DBOS, client: DBOSClient) -> None:
    @DBOS.durable_object("AsyncTicker")
    class AsyncTicker(DurableObject):
        @DBOS.workflow(name="AsyncTicker.tick")
        def tick(self, scheduled_at: datetime, context: Any) -> None:
            pass

    await DBOS.register_queue_async("async_ticker_queue", partition_concurrency=1)
    await client.create_schedule_async(
        schedule_name="async-ticker",
        workflow_name="AsyncTicker.tick",
        schedule="0 0 1 1 *",
        queue_name="async_ticker_queue",
        object_name="AsyncTicker",
        object_id="t1",
        queue_partition_key="t1",
    )
    sched = await client.get_schedule_async("async-ticker")
    assert sched is not None
    assert (sched["object_name"], sched["object_id"], sched["queue_partition_key"]) == (
        "AsyncTicker",
        "t1",
        "t1",
    )
    await client.delete_schedule_async("async-ticker")


def test_delete_pattern(dbos: DBOS) -> None:
    @DBOS.durable_object("Deletable")
    class Deletable(DurableObject):
        @DBOS.workflow()
        def remember(self, text: str) -> None:
            self.state.set("text", text)

        @DBOS.workflow()
        def on_delete(self) -> None:
            for wf in DBOS.list_workflows(
                object_name=self.object_name,
                object_id=self.object_id,
                status=["ENQUEUED", "DELAYED"],
            ):
                DBOS.cancel_workflow(wf.workflow_id)
            self.state.clear_all()

    DBOS.register_queue("deletable_queue")
    obj = Deletable.ref("d")
    obj.remember("kept until deleted")
    with SetEnqueueOptions(delay_seconds=3600):
        later = DBOS.enqueue_workflow("deletable_queue", obj.remember, "too late")
    obj.on_delete()
    assert obj.state.keys() == []
    assert later.get_status().status == "CANCELLED"


def test_rename_application_moves_state(dbos: DBOS) -> None:
    @DBOS.durable_object("Renamed")
    class Renamed(DurableObject):
        pass

    Renamed.ref("r").state.set("k", "v")
    old_name = dbos._sys_db.app_name
    assert old_name is not None
    counts = dbos._sys_db.rename_application(old_name, "renamed-app")
    assert counts["object_state"] == 1
    with dbos._sys_db.engine.begin() as c:
        owner = c.execute(
            sa.select(SystemSchema.durable_object_state.c.application_name)
        ).scalar_one()
    assert owner == "renamed-app"


def test_sql_enqueue_function_takes_an_object(
    dbos: DBOS, skip_with_sqlite: None
) -> None:
    @DBOS.durable_object("SqlEnqueued")
    class SqlEnqueued(DurableObject):
        @DBOS.workflow(name="SqlEnqueued.run")
        def run(self, value: str) -> str:
            return f"{self.object_id}:{value}"

    DBOS.register_queue("sql_queue")
    schema = dbos._sys_db.schema
    with dbos._sys_db.engine.begin() as c:
        wfid = c.execute(
            sa.text(
                f"SELECT \"{schema}\".enqueue_workflow(workflow_name => 'SqlEnqueued.run', "
                "queue_name => 'sql_queue', positional_args => ARRAY['\"v\"'::json], "
                "object_name => 'SqlEnqueued', object_id => 's1')"
            )
        ).scalar_one()
    with pytest.raises(DBAPIError, match="given together"):
        with dbos._sys_db.engine.begin() as c:
            c.execute(
                sa.text(
                    f"SELECT \"{schema}\".enqueue_workflow(workflow_name => 'SqlEnqueued.run', "
                    "queue_name => 'sql_queue', object_name => 'SqlEnqueued')"
                )
            )
    assert DBOS.retrieve_workflow(wfid).get_result() == "s1:v"

import threading
import time
from typing import Any, List, cast

import pytest
import sqlalchemy as sa

from dbos import DBOS, DBOSConfig, SetWorkflowID, _sys_db
from dbos._serialization import DefaultSerializer
from dbos._sys_db import SystemDatabase, _dbos_null_topic
from dbos._utils import LoopAwareEvent


def test_notification_polling_batches_waiters(
    dbos: DBOS,
    config: DBOSConfig,
    monkeypatch: pytest.MonkeyPatch,
    skip_with_sharding: None,
) -> None:
    @DBOS.workflow()
    def seed(key: str) -> None:
        DBOS.set_event(key, "value")
        DBOS.write_stream(key, "first")
        DBOS.write_stream(key, "second")

    with SetWorkflowID("poll-ready"):
        seed("ready")
    with SetWorkflowID("poll-other"):
        seed("other")

    DBOS.send("poll-ready", "message", "ready")
    DBOS.send("poll-ready", "null topic")
    DBOS.send("poll-ready", "already consumed", "consumed")
    DBOS.send("poll-other", "other message", "other")

    notifications = dbos._sys_db.tables.notifications
    with dbos._sys_db.engine.begin() as conn:
        conn.execute(
            sa.update(notifications)
            .where(notifications.c.topic == "consumed")
            .values(consumed=True)
        )

    peer = SystemDatabase.create(
        system_database_url=cast(str, config["system_database_url"]),
        engine_kwargs={},
        engine=None,
        schema=dbos._sys_db.schema,
        serializer=DefaultSerializer(),
        executor_id="poll-peer",
        use_listen_notify=False,
    )
    statements: List[str] = []

    def count_selects(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if statement.lstrip().upper().startswith(("SELECT", "WITH")):
            statements.append(statement)

    class SingleIterationClock:
        def sleep(self, seconds: float) -> None:
            if threading.current_thread() is threading.main_thread():
                peer._run_background_processes = False
            else:
                time.sleep(seconds)

        def __getattr__(self, name: str) -> Any:
            return getattr(time, name)

    sa.event.listen(peer.engine, "before_cursor_execute", count_selects)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(_sys_db, "time", SingleIterationClock())
            peer._run_background_processes = True
            peer._notification_listener_polling()
            assert statements == []

            expected: List[tuple[LoopAwareEvent, bool]] = []
            for event_map in (
                peer.notifications_map,
                peer.workflow_events_map,
                peer.streams_map,
            ):

                def add_waiter(payload: str, wfid: str, key: str, ready: bool) -> None:
                    waiter = LoopAwareEvent()
                    event_map.add(payload, waiter, (wfid, key, None))
                    expected.append((waiter, ready))

                # A real match in each of three batches, plus a second waiter
                # under the same key. Wrong pairs must not match merely because
                # both component values exist in different rows.
                add_waiter("first", "poll-ready", "ready", True)
                for index in range(399):
                    if index == 199:
                        add_waiter("middle", "poll-other", "other", True)
                    else:
                        add_waiter(
                            f"missing-{index}", f"missing-{index}", "ready", False
                        )
                for payload, workflow_id, key, ready in (
                    ("last", "poll-ready", "ready", True),
                    ("wrong-key", "poll-ready", "other", False),
                    ("wrong-workflow", "poll-other", "ready", False),
                    ("consumed", "poll-ready", "consumed", False),
                    (
                        "null-topic",
                        "poll-ready",
                        _dbos_null_topic,
                        event_map is peer.notifications_map,
                    ),
                ):
                    add_waiter(payload, workflow_id, key, ready)
                add_waiter("last", "poll-ready", "ready", True)

            peer._run_background_processes = True
            peer._notification_listener_polling()

            for waiter, ready in expected:
                assert waiter.is_set() == ready

            # 405 registered keys per map: no more than three queries per map
            # with 200-key chunks (rather than 1,215 database round trips).
            assert len(statements) <= 9
    finally:
        peer.destroy()

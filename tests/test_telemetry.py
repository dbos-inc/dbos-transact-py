import asyncio
import logging
import os
import sqlite3
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, List, Optional

import pytest
import sqlalchemy as sa
from inline_snapshot import snapshot
from opentelemetry import _logs
from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry._logs import get_logger_provider
from opentelemetry.instrumentation.logging.handler import LoggingHandler
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from opentelemetry.trace.span import format_trace_id

try:
    import opentelemetry.logs._internal as otel_logs_internal  # type: ignore
except ModuleNotFoundError:
    import opentelemetry._logs._internal as otel_logs_internal

import dbos._logger
from dbos import (
    DBOS,
    DBOSClient,
    DBOSConfig,
    PropagateOtelContext,
    SetWorkflowAttributes,
)
from dbos._dbos import WorkflowHandle
from dbos._logger import DBOSLogTransformer, add_otlp_to_all_loggers, dbos_logger
from dbos._schemas.system_database import SystemSchema
from dbos._utils import GlobalParams
from tests.conftest import (
    TestOtelType,
    retry_until_success,
    retry_until_success_async,
    set_workflow_status,
)


@dataclass
class BasicSpan:
    content: str
    children: list["BasicSpan"] = field(default_factory=list)
    parent_id: Optional[int] = field(repr=False, compare=False, default=None)


def finished_spans(
    exporter: InMemorySpanExporter, name: str, count: int
) -> Callable[[], List[ReadableSpan]]:
    """A retry check for count finished spans named name: a polling handle sees SUCCESS
    before the executing thread ends the workflow span."""

    def check() -> List[ReadableSpan]:
        spans = [s for s in exporter.get_finished_spans() if s.name == name]
        assert len(spans) == count, spans
        return spans

    return check


def test_spans(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    exporter, log_processor, log_exporter = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["otlp_attributes"] = {"foo": "bar"}
    config["enable_otlp"] = True
    DBOS(config=config)
    DBOS.launch()

    provider = trace.get_tracer_provider()
    my_tracer = provider.get_tracer("dbos")

    @DBOS.workflow()
    def test_workflow() -> None:
        with my_tracer.start_as_current_span(  # pyright: ignore[reportAttributeAccessIssue]
            "manual_span"
        ):
            test_step()
            current_span = DBOS.span
            subspan = DBOS.tracer.start_span(
                {"name": "a new span"}, parent=current_span
            )
            # Note: DBOS.tracer.start_span() does not set the new span as the current span. So this log is still attached to the workflow span.
            DBOS.logger.info("This is a test_workflow")
            subspan.add_event("greeting_event", {"name": "a new event"})
            DBOS.tracer.end_span(subspan)

    @DBOS.step()
    def test_step() -> None:
        DBOS.logger.info("This is a test_step")
        return

    log_processor.force_flush(timeout_millis=5000)
    log_exporter.clear()  # Clear any logs generated during setup
    exporter.clear()

    test_workflow()

    expected_log_bodies = {"This is a test_step", "This is a test_workflow"}

    log_processor.force_flush(timeout_millis=5000)
    logs = [
        l
        for l in log_exporter.get_finished_logs()
        if l.log_record.body in expected_log_bodies
    ]
    assert len(logs) == 2
    for log in logs:
        assert log.log_record.attributes is not None
        assert (
            log.log_record.attributes["applicationVersion"] == DBOS.application_version
        )
        assert log.log_record.attributes["executorID"] == GlobalParams.executor_id
        assert log.log_record.attributes["foo"] == "bar"
        # Make sure the log record has a span_id and trace_id
        assert log.log_record.span_id is not None and log.log_record.span_id > 0
        assert log.log_record.trace_id is not None and log.log_record.trace_id > 0
        assert log.log_record.attributes["traceId"] == format_trace_id(
            log.log_record.trace_id
        )

    spans = exporter.get_finished_spans()

    for span in spans:
        if span.name == "manual_span":
            # Skip the manual span because it was not created by DBOS.tracer
            continue
        assert span.attributes is not None
        assert span.attributes["applicationVersion"] == DBOS.application_version
        assert span.attributes["executorID"] == GlobalParams.executor_id
        assert span.context is not None
        assert span.attributes["foo"] == "bar"
        assert "queueName" not in span.attributes
        assert span.context.span_id > 0
        assert span.context.trace_id > 0

    assert spans[0].name == test_step.__qualname__
    assert spans[1].name == "a new span"
    assert spans[3].name == test_workflow.__qualname__

    assert spans[0].parent.span_id == spans[2].context.span_id  # type: ignore
    assert spans[1].parent.span_id == spans[2].context.span_id  # type: ignore
    assert spans[2].parent.span_id == spans[3].context.span_id  # type: ignore
    assert spans[3].parent == None

    # Span ID and trace ID should match the log record
    # For pyright
    assert spans[0].context is not None
    assert spans[2].context is not None
    assert logs[0].log_record.span_id == spans[0].context.span_id
    assert logs[0].log_record.trace_id == spans[0].context.trace_id
    assert logs[1].log_record.span_id == spans[2].context.span_id
    assert logs[1].log_record.trace_id == spans[2].context.trace_id

    # Test the span tree structure
    basic_spans = {
        span.context.span_id: BasicSpan(  # pyright: ignore[reportOptionalMemberAccess]
            content=span.name, parent_id=span.parent.span_id if span.parent else None
        )
        for span in spans
    }
    root_span = None
    for basic_span in basic_spans.values():
        if basic_span.parent_id is None:
            root_span = basic_span
        else:
            parent_id = basic_span.parent_id
            parent_span = basic_spans[parent_id]
            parent_span.children.append(basic_span)

    assert len(spans) == 4
    # Make sure the span tree structure is correct
    assert root_span == snapshot(
        BasicSpan(
            content="test_spans.<locals>.test_workflow",
            children=[
                BasicSpan(
                    content="manual_span",
                    children=[
                        BasicSpan(content="test_spans.<locals>.test_step"),
                        BasicSpan(content="a new span"),
                    ],
                )
            ],
        )
    )


@pytest.mark.asyncio
async def test_spans_async(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    exporter, log_processor, log_exporter = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["otlp_attributes"] = {"foo": "bar"}
    config["enable_otlp"] = True
    DBOS(config=config)
    DBOS.launch()

    provider = trace.get_tracer_provider()
    my_tracer = provider.get_tracer("dbos")

    @DBOS.workflow()
    async def test_workflow() -> None:
        with my_tracer.start_as_current_span(  # pyright: ignore[reportAttributeAccessIssue]
            "manual_span"
        ):
            await test_step()
            current_span = DBOS.span
            subspan = DBOS.tracer.start_span(
                {"name": "a new span"}, parent=current_span
            )
            # Note: DBOS.tracer.start_span() does not set the new span as the current span. So this log is still attached to the workflow span.
            DBOS.logger.info("This is a test_workflow")
            subspan.add_event("greeting_event", {"name": "a new event"})
            DBOS.tracer.end_span(subspan)

    @DBOS.step()
    async def test_step() -> None:
        DBOS.logger.info("This is a test_step")
        return

    log_processor.force_flush(timeout_millis=5000)
    log_exporter.clear()  # Clear any logs generated during setup
    exporter.clear()

    expected_log_bodies = {"This is a test_step", "This is a test_workflow"}

    await test_workflow()

    log_processor.force_flush(timeout_millis=5000)
    logs = [
        l
        for l in log_exporter.get_finished_logs()
        if l.log_record.body in expected_log_bodies
    ]
    assert len(logs) == 2
    for log in logs:
        assert log.log_record.attributes is not None
        assert (
            log.log_record.attributes["applicationVersion"] == DBOS.application_version
        )
        assert log.log_record.attributes["executorID"] == GlobalParams.executor_id
        # Make sure the log record has a span_id and trace_id
        assert log.log_record.span_id is not None and log.log_record.span_id > 0
        assert log.log_record.trace_id is not None and log.log_record.trace_id > 0
        assert log.log_record.attributes["traceId"] == format_trace_id(
            log.log_record.trace_id
        )

    spans = exporter.get_finished_spans()

    assert len(spans) == 4

    for span in spans:
        if span.name == "manual_span":
            # Skip the manual span because it was not created by DBOS.tracer
            continue
        assert span.attributes is not None
        assert span.attributes["applicationVersion"] == DBOS.application_version
        assert span.attributes["executorID"] == GlobalParams.executor_id
        assert span.context is not None
        assert span.context.span_id > 0
        assert span.context.trace_id > 0

    assert spans[0].name == test_step.__qualname__
    assert spans[1].name == "a new span"
    assert spans[3].name == test_workflow.__qualname__

    assert spans[0].parent.span_id == spans[2].context.span_id  # type: ignore
    assert spans[1].parent.span_id == spans[2].context.span_id  # type: ignore
    assert spans[2].parent.span_id == spans[3].context.span_id  # type: ignore
    assert spans[3].parent == None

    # Span ID and trace ID should match the log record
    assert spans[0].context is not None
    assert spans[2].context is not None
    assert logs[0].log_record.span_id == spans[0].context.span_id
    assert logs[0].log_record.trace_id == spans[0].context.trace_id
    assert logs[1].log_record.span_id == spans[2].context.span_id
    assert logs[1].log_record.trace_id == spans[2].context.trace_id

    # Test the span tree structure
    basic_spans = {
        span.context.span_id: BasicSpan(  # pyright: ignore[reportOptionalMemberAccess]
            content=span.name, parent_id=span.parent.span_id if span.parent else None
        )
        for span in spans
    }
    root_span = None
    for basic_span in basic_spans.values():
        if basic_span.parent_id is None:
            root_span = basic_span
        else:
            parent_id = basic_span.parent_id
            parent_span = basic_spans[parent_id]
            parent_span.children.append(basic_span)

    assert len(spans) == 4
    # Make sure the span tree structure is correct
    assert root_span == snapshot(
        BasicSpan(
            content="test_spans_async.<locals>.test_workflow",
            children=[
                BasicSpan(
                    content="manual_span",
                    children=[
                        BasicSpan(content="test_spans_async.<locals>.test_step"),
                        BasicSpan(content="a new span"),
                    ],
                )
            ],
        )
    )


def test_disable_otlp_no_spans(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    exporter, log_processor, log_exporter = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["otlp_attributes"] = {"foo": "bar"}
    config["enable_otlp"] = False
    DBOS(config=config)
    DBOS.launch()

    @DBOS.workflow()
    def test_workflow() -> None:
        test_step()
        DBOS.logger.info("This is a test_workflow")

    @DBOS.step()
    def test_step() -> None:
        DBOS.logger.info("This is a test_step")
        return

    log_processor.force_flush(timeout_millis=5000)
    log_exporter.clear()  # Clear any logs generated during setup
    exporter.clear()

    expected_log_bodies = {"This is a test_step", "This is a test_workflow"}

    # DBOS attaches no OTLP handler when disabled, so route its logs to the collector here.
    handler = LoggingHandler(logger_provider=get_logger_provider())
    dbos_logger.addHandler(handler)
    try:
        test_workflow()
    finally:
        dbos_logger.removeHandler(handler)

    log_processor.force_flush(timeout_millis=5000)
    logs = [
        l
        for l in log_exporter.get_finished_logs()
        if l.log_record.body in expected_log_bodies
    ]
    assert len(logs) == 2
    for log in logs:
        assert log.log_record.attributes is not None
        assert (
            log.log_record.attributes["applicationVersion"] == DBOS.application_version
        )
        assert log.log_record.attributes["executorID"] == GlobalParams.executor_id
        assert log.log_record.attributes["foo"] == "bar"
        # We disable OTLP, so no span_id or trace_id should be present
        assert log.log_record.span_id is not None and log.log_record.span_id == 0
        assert log.log_record.trace_id is not None and log.log_record.trace_id == 0
        assert log.log_record.attributes.get("traceId") is None

    spans = exporter.get_finished_spans()

    # No spans should be created since OTLP is disabled
    assert len(spans) == 0


def test_queue_span_has_queue_name(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    exporter, log_processor, log_exporter = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.workflow()
    def queued_workflow() -> str:
        return "queued_result"

    DBOS.launch()
    DBOS.register_queue("test_queue")

    log_processor.force_flush(timeout_millis=5000)
    log_exporter.clear()
    exporter.clear()

    handle = DBOS.enqueue_workflow("test_queue", queued_workflow)
    result = handle.get_result()
    assert result == "queued_result"

    span = retry_until_success(
        finished_spans(exporter, queued_workflow.__qualname__, 1),
        interval=0.1,
        max_attempts=50,
    )[0]
    assert span.attributes is not None
    assert span.attributes["queueName"] == "test_queue"
    assert span.attributes["operationType"] == "workflow"
    assert span.attributes["applicationVersion"] == DBOS.application_version
    assert span.attributes["executorID"] == GlobalParams.executor_id
    assert span.attributes["operationUUID"] == handle.workflow_id


def test_start_workflow_inherits_caller_trace(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """DBOS.start_workflow runs on an executor thread, which does not inherit
    contextvars. Its span must still parent to the span active at the call site,
    matching a direct call and DBOS.start_workflow_async."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.step()
    def a_step() -> None:
        pass

    @DBOS.workflow()
    def a_workflow() -> str:
        a_step()
        return "done"

    DBOS.launch()
    exporter.clear()

    my_tracer = trace.get_tracer_provider().get_tracer("dbos")
    with my_tracer.start_as_current_span(
        "caller"
    ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
        caller_ctx = caller.get_span_context()
        handle = DBOS.start_workflow(a_workflow)
        assert handle.get_result() == "done"

    spans = exporter.get_finished_spans()
    workflow_spans = [s for s in spans if s.name == a_workflow.__qualname__]
    assert len(workflow_spans) == 1
    workflow_span = workflow_spans[0]
    assert workflow_span.context is not None
    assert workflow_span.context.trace_id == caller_ctx.trace_id
    assert workflow_span.parent is not None
    assert workflow_span.parent.span_id == caller_ctx.span_id

    # Steps still parent to the workflow span, so the whole chain is on one trace.
    step_spans = [s for s in spans if s.name == a_step.__qualname__]
    assert len(step_spans) == 1
    assert step_spans[0].parent is not None
    assert step_spans[0].parent.span_id == workflow_span.context.span_id


def test_start_workflow_without_caller_span_is_root(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """With no span active at the call site, the workflow span still roots its own trace."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.workflow()
    def a_workflow() -> str:
        return "done"

    DBOS.launch()
    exporter.clear()

    handle = DBOS.start_workflow(a_workflow)
    assert handle.get_result() == "done"

    workflow_spans = [
        s for s in exporter.get_finished_spans() if s.name == a_workflow.__qualname__
    ]
    assert len(workflow_spans) == 1
    assert workflow_spans[0].parent is None


def test_propagate_otel_context_queued_workflow_joins_caller_trace(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """A queued workflow runs after the enqueuing context is gone, so it only joins the
    caller's trace if PropagateOtelContext recorded that trace with the workflow."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.step()
    def a_step() -> None:
        pass

    @DBOS.workflow()
    def a_workflow() -> str:
        a_step()
        return "done"

    DBOS.launch()
    DBOS.register_queue("otel_queue")
    exporter.clear()

    my_tracer = trace.get_tracer_provider().get_tracer("dbos")
    with my_tracer.start_as_current_span(
        "caller"
    ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
        caller_ctx = caller.get_span_context()
        with PropagateOtelContext():
            traced = DBOS.enqueue_workflow("otel_queue", a_workflow)
        untraced = DBOS.enqueue_workflow("otel_queue", a_workflow)
    assert traced.get_result() == "done"
    assert untraced.get_result() == "done"

    retry_until_success(
        finished_spans(exporter, a_workflow.__qualname__, 2),
        interval=0.1,
        max_attempts=50,
    )
    spans = exporter.get_finished_spans()
    by_workflow_id = {
        s.attributes["operationUUID"]: s
        for s in spans
        if s.name == a_workflow.__qualname__ and s.attributes
    }

    traced_span = by_workflow_id[traced.workflow_id]
    assert traced_span.context is not None
    assert traced_span.context.trace_id == caller_ctx.trace_id
    assert traced_span.parent is not None
    assert traced_span.parent.span_id == caller_ctx.span_id
    # The workflow span keeps its DBOS attributes on the caller's trace.
    assert traced_span.attributes is not None
    assert traced_span.attributes["queueName"] == "otel_queue"

    # Steps still parent to the workflow span rather than to the restored context.
    step_spans = [
        s
        for s in spans
        if s.name == a_step.__qualname__
        and s.parent
        and s.parent.span_id == traced_span.context.span_id
    ]
    assert len(step_spans) == 1

    # Without PropagateOtelContext, a queued workflow still roots its own trace.
    untraced_span = by_workflow_id[untraced.workflow_id]
    assert untraced_span.context is not None
    assert untraced_span.parent is None
    assert untraced_span.context.trace_id != caller_ctx.trace_id


@pytest.mark.asyncio
async def test_propagate_otel_context_queued_async_workflow_joins_caller_trace(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """Async workflows run through _execute_workflow_async, a separate call site from
    the sync executor path, so the restored context needs its own coverage there."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.step()
    async def a_step() -> None:
        pass

    @DBOS.workflow()
    async def a_workflow() -> str:
        await a_step()
        return "done"

    DBOS.launch()
    await DBOS.register_queue_async("async_otel_queue")
    exporter.clear()

    my_tracer = trace.get_tracer_provider().get_tracer("dbos")
    with my_tracer.start_as_current_span(
        "caller"
    ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
        caller_ctx = caller.get_span_context()
        with PropagateOtelContext():
            traced = await DBOS.enqueue_workflow_async("async_otel_queue", a_workflow)
        untraced = await DBOS.enqueue_workflow_async("async_otel_queue", a_workflow)
    assert (await traced.get_result()) == "done"
    assert (await untraced.get_result()) == "done"

    await retry_until_success_async(
        finished_spans(exporter, a_workflow.__qualname__, 2),
        interval=0.1,
        max_attempts=50,
    )
    spans = exporter.get_finished_spans()
    by_workflow_id = {
        s.attributes["operationUUID"]: s
        for s in spans
        if s.name == a_workflow.__qualname__ and s.attributes
    }

    traced_span = by_workflow_id[traced.workflow_id]
    assert traced_span.context is not None
    assert traced_span.context.trace_id == caller_ctx.trace_id
    assert traced_span.parent is not None
    assert traced_span.parent.span_id == caller_ctx.span_id

    # Async steps still parent to the workflow span.
    step_spans = [
        s
        for s in spans
        if s.name == a_step.__qualname__
        and s.parent
        and s.parent.span_id == traced_span.context.span_id
    ]
    assert len(step_spans) == 1

    untraced_span = by_workflow_id[untraced.workflow_id]
    assert untraced_span.context is not None
    assert untraced_span.parent is None
    assert untraced_span.context.trace_id != caller_ctx.trace_id


def test_propagate_otel_context_survives_recovery(
    config: DBOSConfig,
    setup_in_memory_otlp_collector: TestOtelType,
    cleanup_test_databases: None,
) -> None:
    """A recovered workflow re-executes in a context with no ambient trace, so it must
    rebuild its parent from the carrier persisted with the workflow."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    dbos = DBOS(config=config)

    @DBOS.workflow()
    def a_workflow() -> str:
        return "done"

    DBOS.launch()
    exporter.clear()

    my_tracer = trace.get_tracer_provider().get_tracer("dbos")
    with my_tracer.start_as_current_span(
        "caller"
    ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
        caller_ctx = caller.get_span_context()
        with PropagateOtelContext():
            handle = DBOS.start_workflow(a_workflow)
    assert handle.get_result() == "done"

    exporter.clear()
    set_workflow_status(dbos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = DBOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    assert recovery_handles[0].get_result() == "done"

    recovered = retry_until_success(
        finished_spans(exporter, a_workflow.__qualname__, 1),
        interval=0.1,
        max_attempts=50,
    )
    assert recovered[0].context is not None
    assert recovered[0].context.trace_id == caller_ctx.trace_id
    assert recovered[0].parent is not None
    assert recovered[0].parent.span_id == caller_ctx.span_id


@pytest.mark.parametrize("otel_outermost", [True, False])
def test_propagate_otel_context_composes_with_workflow_attributes(
    dbos: DBOS,
    setup_in_memory_otlp_collector: TestOtelType,
    otel_outermost: bool,
) -> None:
    """The carrier lives outside workflow_attributes, so the two context managers can be
    nested in either order without one replacing the other's attributes."""

    @DBOS.workflow()
    def a_workflow() -> str:
        return "done"

    my_tracer = trace.get_tracer_provider().get_tracer("dbos")
    with my_tracer.start_as_current_span(
        "caller"
    ):  # pyright: ignore[reportAttributeAccessIssue]
        if otel_outermost:
            with PropagateOtelContext(), SetWorkflowAttributes({"customer": "acme"}):
                handle = DBOS.start_workflow(a_workflow)
        else:
            with SetWorkflowAttributes({"customer": "acme"}), PropagateOtelContext():
                handle = DBOS.start_workflow(a_workflow)
    assert handle.get_result() == "done"

    attributes = DBOS.retrieve_workflow(handle.workflow_id).get_status().attributes
    assert attributes is not None
    assert attributes["customer"] == "acme"
    assert "traceparent" in attributes["dbos.otelContext"]


def test_propagate_otel_context_without_active_span_is_noop(
    dbos: DBOS, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """With no span to propagate, nothing is recorded rather than an empty carrier."""

    @DBOS.workflow()
    def a_workflow() -> str:
        return "done"

    with PropagateOtelContext():
        handle = DBOS.start_workflow(a_workflow)
    assert handle.get_result() == "done"

    assert DBOS.retrieve_workflow(handle.workflow_id).get_status().attributes is None


def test_client_otel_context_joins_caller_trace(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """The EnqueueOptions.otel_context field is the client-side PropagateOtelContext: a
    workflow enqueued from outside the application still joins the caller's trace."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.workflow()
    def client_workflow() -> str:
        return "done"

    DBOS.launch()
    DBOS.register_queue("client_otel_queue")
    exporter.clear()

    assert config["system_database_url"] is not None
    client = DBOSClient(system_database_url=config["system_database_url"])
    try:
        my_tracer = trace.get_tracer_provider().get_tracer("dbos")
        with my_tracer.start_as_current_span(
            "caller"
        ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
            caller_ctx = caller.get_span_context()
            handle: WorkflowHandle[str] = client.enqueue(
                {
                    "queue_name": "client_otel_queue",
                    "workflow_name": client_workflow.__qualname__,
                    "otel_context": otel_context.get_current(),
                }
            )
        assert handle.get_result() == "done"
    finally:
        client.destroy()

    span = retry_until_success(
        finished_spans(exporter, client_workflow.__qualname__, 1),
        interval=0.1,
        max_attempts=50,
    )[0]
    assert span.context is not None
    assert span.context.trace_id == caller_ctx.trace_id
    assert span.parent is not None
    assert span.parent.span_id == caller_ctx.span_id


def test_malformed_carrier_falls_back_to_caller_trace(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """The carrier lives in the user-writable attributes map, so a bad value must not be
    able to stop a workflow from running. It falls back to the caller's live context
    rather than rooting a detached trace."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.workflow()
    def a_workflow() -> str:
        return "done"

    DBOS.launch()
    exporter.clear()

    my_tracer = trace.get_tracer_provider().get_tracer("dbos")
    # Non-string carrier values make the W3C propagator's regex/len calls raise.
    for poison in [{"traceparent": 42}, {"traceparent": "garbage"}, {"tracestate": 5}]:
        with my_tracer.start_as_current_span(
            "caller"
        ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
            caller_ctx = caller.get_span_context()
            with SetWorkflowAttributes({"dbos.otelContext": poison}):
                handle = DBOS.start_workflow(a_workflow)
            assert handle.get_result() == "done", f"wedged on carrier {poison}"

        workflow_spans = [
            s
            for s in exporter.get_finished_spans()
            if s.name == a_workflow.__qualname__
            and s.attributes
            and s.attributes["operationUUID"] == handle.workflow_id
        ]
        assert len(workflow_spans) == 1
        span = workflow_spans[0]
        # Fell back to the submitted context instead of rooting a new trace.
        assert span.parent is not None, f"carrier {poison} rooted a detached trace"
        assert span.parent.span_id == caller_ctx.span_id
        exporter.clear()


def test_malformed_attributes_do_not_wedge_a_queued_workflow(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """A non-dict attributes value reaches the dequeue path unvalidated (DBOSClient.enqueue
    does not check it), where reading the carrier used to raise and strand the row PENDING.
    """
    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    dbos = DBOS(config=config)

    @DBOS.workflow()
    def a_workflow() -> str:
        return "done"

    DBOS.launch()
    DBOS.register_queue("malformed_attrs_queue")

    handle = DBOS.enqueue_workflow("malformed_attrs_queue", a_workflow)
    # Bypass validate_workflow_attributes the way an unvalidated client enqueue would.
    with dbos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .values({"attributes": "not-a-dict"})
            .where(SystemSchema.workflow_status.c.workflow_uuid == handle.workflow_id)
        )

    def completed() -> str:
        status = DBOS.retrieve_workflow(handle.workflow_id).get_status().status
        assert status == "SUCCESS", f"workflow stuck in {status}"
        return status

    retry_until_success(completed, interval=0.5, max_attempts=20)


def test_propagate_otel_context_does_not_persist_baggage(
    dbos: DBOS, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """Baggage is unbounded and commonly carries user data, so it must not be folded into
    the durable carrier -- the attributes column is GIN-indexed and widely readable."""
    from opentelemetry import baggage

    @DBOS.workflow()
    def a_workflow() -> str:
        return "done"

    my_tracer = trace.get_tracer_provider().get_tracer("dbos")
    with my_tracer.start_as_current_span(
        "caller"
    ):  # pyright: ignore[reportAttributeAccessIssue]
        ctx = baggage.set_baggage("tenant", "acme")
        ctx = baggage.set_baggage("blob", "V" * 4000, context=ctx)
        with PropagateOtelContext(ctx):
            handle = DBOS.start_workflow(a_workflow)
    assert handle.get_result() == "done"

    attributes = DBOS.retrieve_workflow(handle.workflow_id).get_status().attributes
    assert attributes is not None
    carrier = attributes["dbos.otelContext"]
    assert "traceparent" in carrier
    assert set(carrier) <= {
        "traceparent",
        "tracestate",
    }, f"unexpected keys: {set(carrier)}"


def test_workflows_run_without_opentelemetry(tmp_path: Path) -> None:
    """opentelemetry is an optional extra and OTLP is off by default, so nothing on the
    workflow execution path may import it. Runs in a subprocess because the blocker must
    be installed before dbos is imported, and this suite needs the real package."""
    sqlite_path = tmp_path / "otel_absent.sqlite"
    connection = sqlite3.connect(sqlite_path)
    try:
        connection.execute("PRAGMA journal_mode=WAL")
    finally:
        connection.close()

    script = os.path.join(os.path.dirname(__file__), "otel_absent_script.py")
    result = subprocess.run(
        [sys.executable, script, str(sqlite_path)],
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, (
        f"workflows failed without opentelemetry installed\n"
        f"--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}"
    )
    assert "OK" in result.stdout


def test_propagate_explicit_otel_context_to_inline_workflow(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """An inline workflow call honours the carrier, so an explicitly passed context reaches
    it on the first attempt and not only after a recovery."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.step()
    def a_step() -> None:
        pass

    @DBOS.workflow()
    def a_workflow() -> str:
        a_step()
        return "done"

    DBOS.launch()
    my_tracer = trace.get_tracer_provider().get_tracer("dbos")

    # A context captured elsewhere, not the one ambient at the call site.
    with my_tracer.start_as_current_span(
        "elsewhere"
    ) as elsewhere:  # pyright: ignore[reportAttributeAccessIssue]
        elsewhere_ctx = elsewhere.get_span_context()
        saved = otel_context.get_current()

    exporter.clear()
    with my_tracer.start_as_current_span(
        "caller"
    ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
        caller_ctx = caller.get_span_context()
        with PropagateOtelContext(saved):
            assert a_workflow() == "done"

    workflow_spans = [
        s for s in exporter.get_finished_spans() if s.name == a_workflow.__qualname__
    ]
    assert len(workflow_spans) == 1
    span = workflow_spans[0]
    assert span.context is not None
    assert span.parent is not None
    # The explicit context wins over the span ambient at the call site.
    assert span.parent.span_id == elsewhere_ctx.span_id
    assert span.parent.span_id != caller_ctx.span_id
    assert span.context.trace_id == elsewhere_ctx.trace_id

    # Steps still parent to the workflow span.
    step_spans = [
        s for s in exporter.get_finished_spans() if s.name == a_step.__qualname__
    ]
    assert len(step_spans) == 1
    assert step_spans[0].parent is not None
    assert step_spans[0].parent.span_id == span.context.span_id


def test_inline_workflow_without_carrier_keeps_caller_trace(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """Without a carrier the inline path is unchanged: the ambient caller span is the parent."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.workflow()
    def a_workflow() -> str:
        return "done"

    DBOS.launch()
    exporter.clear()

    my_tracer = trace.get_tracer_provider().get_tracer("dbos")
    with my_tracer.start_as_current_span(
        "caller"
    ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
        caller_ctx = caller.get_span_context()
        assert a_workflow() == "done"

    workflow_spans = [
        s for s in exporter.get_finished_spans() if s.name == a_workflow.__qualname__
    ]
    assert len(workflow_spans) == 1
    assert workflow_spans[0].parent is not None
    assert workflow_spans[0].parent.span_id == caller_ctx.span_id


@pytest.mark.asyncio
async def test_propagate_explicit_otel_context_to_inline_async_workflow(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    """Async inline calls run through Outcome.Pending, a separate wrapper path from the
    sync one, so the carrier needs its own coverage there."""
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)

    @DBOS.workflow()
    async def a_workflow() -> str:
        return "done"

    DBOS.launch()
    my_tracer = trace.get_tracer_provider().get_tracer("dbos")

    with my_tracer.start_as_current_span(
        "elsewhere"
    ) as elsewhere:  # pyright: ignore[reportAttributeAccessIssue]
        elsewhere_ctx = elsewhere.get_span_context()
        saved = otel_context.get_current()

    exporter.clear()
    with my_tracer.start_as_current_span(
        "caller"
    ) as caller:  # pyright: ignore[reportAttributeAccessIssue]
        caller_ctx = caller.get_span_context()
        with PropagateOtelContext(saved):
            assert (await a_workflow()) == "done"

    workflow_spans = [
        s for s in exporter.get_finished_spans() if s.name == a_workflow.__qualname__
    ]
    assert len(workflow_spans) == 1
    assert workflow_spans[0].parent is not None
    assert workflow_spans[0].parent.span_id == elsewhere_ctx.span_id
    assert workflow_spans[0].parent.span_id != caller_ctx.span_id


def test_destroy_detaches_otlp_logging(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType
) -> None:
    def attached() -> tuple[list[logging.Handler], list[logging.Filter]]:
        handlers: list[logging.Handler] = [
            h for h in dbos_logger.handlers if isinstance(h, LoggingHandler)
        ]
        filters: list[logging.Filter] = [
            f for f in dbos_logger.filters if isinstance(f, DBOSLogTransformer)
        ]
        return handlers, filters

    DBOS.destroy(destroy_registry=True)
    assert attached() == ([], [])
    config["enable_otlp"] = True
    previous_handler: Optional[logging.Handler] = None
    for _ in range(2):
        DBOS(config=config)
        DBOS.launch()
        handlers, filters = attached()
        assert len(handlers) == 1 and len(filters) == 1
        # Each cycle builds a new handler rather than reusing the last one
        assert handlers[0] is not previous_handler
        previous_handler = handlers[0]
        DBOS.destroy(destroy_registry=True)
        assert attached() == ([], [])


# OTel's own non-propagating loggers. LoggingHandler.emit() reports re-entrancy
# through the first one, and the SDK's export path guards itself with the second.
OTEL_GUARD_LOGGERS = [
    "opentelemetry.instrumentation.logging.handler.internal",
    "opentelemetry.sdk._logs._internal.export.propagate.false",
]


def _detach_everywhere(handler: logging.Handler) -> None:
    logging.root.removeHandler(handler)
    for name in list(logging.root.manager.loggerDict):
        logging.getLogger(name).removeHandler(handler)


def test_add_otlp_to_all_loggers_skips_otel_guard_loggers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # add_otlp_to_all_loggers only runs under DBOS Cloud, so drive it directly.
    from opentelemetry.instrumentation.logging.handler import LoggingHandler
    from opentelemetry.sdk._logs import LoggerProvider
    from opentelemetry.sdk._logs import export as _sdk_log_export  # noqa: F401

    handler = LoggingHandler(logger_provider=LoggerProvider(), log_code_attributes=True)

    # A non-OTel logger opting out of propagation: what the fan-out is meant to catch.
    app_logger = logging.getLogger("tests.test_telemetry.nonpropagating")
    app_logger.propagate = False

    for name in OTEL_GUARD_LOGGERS:
        assert not logging.getLogger(name).propagate, (
            f"{name} is expected to be non-propagating; without the skip in "
            "add_otlp_to_all_loggers it would be handed the OTLP handler"
        )

    monkeypatch.setattr(dbos._logger, "_otlp_handler", handler)
    try:
        add_otlp_to_all_loggers()

        assert handler in logging.root.handlers
        assert handler in app_logger.handlers
        for name in OTEL_GUARD_LOGGERS:
            assert handler not in logging.getLogger(name).handlers

        # The real regression: with the guard armed, emit() reports re-entrancy
        # through the internal logger. If the handler were attached to it, that
        # report would re-enter emit() and recurse until the stack blew.
        record = dbos_logger.makeRecord(
            dbos_logger.name, logging.INFO, __file__, 0, "probe", (), None
        )
        token = LoggingHandler._is_emitting.set(True)
        try:
            handler.emit(record)
        finally:
            LoggingHandler._is_emitting.reset(token)
    finally:
        _detach_everywhere(handler)
        app_logger.propagate = True

    assert handler not in logging.root.handlers


def test_otlp_logging_with_third_party_proxy_logger_provider(
    config: DBOSConfig,
    setup_in_memory_otlp_collector: TestOtelType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Third-party LoggerProvider wrappers named ProxyLoggerProvider (e.g. Logfire)
    must not be mistaken for OpenTelemetry's unconfigured ProxyLoggerProvider."""
    _, log_processor, log_exporter = setup_in_memory_otlp_collector

    class ProxyLoggerProvider:
        get_logger = get_logger_provider().get_logger

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    monkeypatch.setattr(_logs, "get_logger_provider", ProxyLoggerProvider)
    try:
        DBOS(config=config)
        log_processor.force_flush(timeout_millis=5000)
        log_exporter.clear()

        DBOS.logger.info("third-party proxy provider log")
        log_processor.force_flush(timeout_millis=5000)
        bodies = [entry.log_record.body for entry in log_exporter.get_finished_logs()]
        assert bodies.count("third-party proxy provider log") == 1
    finally:
        DBOS.destroy(destroy_registry=True)

    # Configured OTLP endpoints must not crash or replace a wrapper without SDK processor hooks.
    config["otlp_logs_endpoints"] = ["http://localhost:4318/v1/logs"]
    try:
        DBOS(config=config)
        log_processor.force_flush(timeout_millis=5000)
        log_exporter.clear()

        DBOS.logger.info("third-party proxy provider with endpoint")
        log_processor.force_flush(timeout_millis=5000)
        bodies = [entry.log_record.body for entry in log_exporter.get_finished_logs()]
        assert bodies.count("third-party proxy provider with endpoint") == 1
    finally:
        DBOS.destroy(destroy_registry=True)

    # OpenTelemetry's own unconfigured ProxyLoggerProvider is still skipped.
    config.pop("otlp_logs_endpoints", None)
    monkeypatch.setattr(
        _logs, "get_logger_provider", otel_logs_internal.ProxyLoggerProvider
    )
    try:
        DBOS(config=config)
        assert not any(isinstance(h, LoggingHandler) for h in dbos_logger.handlers)
    finally:
        DBOS.destroy(destroy_registry=True)


def test_otlp_traces_with_api_only_tracer_provider(
    config: DBOSConfig,
    setup_in_memory_otlp_collector: TestOtelType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A provider built on the OpenTelemetry API alone, like ddtrace's, has no
    # add_span_processor. Configured trace endpoints must not crash DBOS().
    class APIOnlyTracerProvider(trace.TracerProvider):
        def get_tracer(self, *args: object, **kwargs: object) -> trace.Tracer:
            return trace.NoOpTracer()

    warnings: list[str] = []
    monkeypatch.setattr(
        dbos_logger, "warning", lambda msg, *a, **k: warnings.append(str(msg))
    )
    monkeypatch.setattr(trace, "get_tracer_provider", APIOnlyTracerProvider)

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    config["otlp_traces_endpoints"] = ["http://localhost:4318/v1/traces"]
    try:
        DBOS(config=config)

        @DBOS.workflow()
        def api_only_workflow(x: int) -> int:
            return x * 2

        DBOS.launch()
        assert api_only_workflow(2) == 4
    finally:
        DBOS.destroy(destroy_registry=True)

    assert warnings == [
        "Tracer provider does not support adding span processors, "
        "skipping trace exporter setup."
    ]


@pytest.mark.parametrize("is_async", [False, True])
def test_durable_retry_attempt_spans(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType, is_async: bool
) -> None:
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)
    DBOS.launch()

    calls = 0

    def attempt() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError(f"fail {calls}")
        return "ok"

    @DBOS.step(
        name="flaky_sync",
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=3,
    )
    def flaky_sync() -> str:
        return attempt()

    @DBOS.step(
        name="flaky_async",
        durable_retries=True,
        retries_allowed=True,
        interval_seconds=0,
        max_attempts=3,
    )
    async def flaky_async() -> str:
        return attempt()

    @DBOS.workflow()
    def workflow() -> str:
        return flaky_sync()

    @DBOS.workflow()
    async def workflow_async() -> str:
        return await flaky_async()

    exporter.clear()
    assert (asyncio.run(workflow_async()) if is_async else workflow()) == "ok"

    name = "flaky_async" if is_async else "flaky_sync"
    spans = retry_until_success(finished_spans(exporter, name, 3))
    spans = sorted(spans, key=lambda s: s.start_time or 0)
    # Each retried attempt's span fails with its own error; the last one succeeds.
    assert [s.status.status_code for s in spans] == [
        StatusCode.ERROR,
        StatusCode.ERROR,
        StatusCode.OK,
    ]
    assert [s.status.description for s in spans[:2]] == ["fail 1", "fail 2"]


@pytest.mark.parametrize("is_async", [False, True])
def test_retry_event_records_backoff_delay(
    config: DBOSConfig, setup_in_memory_otlp_collector: TestOtelType, is_async: bool
) -> None:
    exporter, _, _ = setup_in_memory_otlp_collector

    DBOS.destroy(destroy_registry=True)
    config["enable_otlp"] = True
    DBOS(config=config)
    DBOS.launch()

    calls = 0

    def attempt() -> str:
        nonlocal calls
        calls += 1
        if calls < 5:
            raise ValueError(f"fail {calls}")
        return "ok"

    @DBOS.step(
        name="flaky_sync",
        retries_allowed=True,
        interval_seconds=0.01,
        backoff_rate=2,
        max_interval_seconds=0.03,
        max_attempts=5,
    )
    def flaky_sync() -> str:
        return attempt()

    @DBOS.step(
        name="flaky_async",
        retries_allowed=True,
        interval_seconds=0.01,
        backoff_rate=2,
        max_interval_seconds=0.03,
        max_attempts=5,
    )
    async def flaky_async() -> str:
        return attempt()

    @DBOS.workflow()
    def workflow() -> str:
        return flaky_sync()

    @DBOS.workflow()
    async def workflow_async() -> str:
        return await flaky_async()

    exporter.clear()
    assert (asyncio.run(workflow_async()) if is_async else workflow()) == "ok"

    name = "flaky_async" if is_async else "flaky_sync"
    (span,) = retry_until_success(finished_spans(exporter, name, 1))
    # The wait doubles after each failure and stops growing at max_interval_seconds.
    assert [(e.attributes or {}).get("retryIntervalSeconds") for e in span.events] == [
        0.01,
        0.02,
        0.03,
        0.03,
    ]

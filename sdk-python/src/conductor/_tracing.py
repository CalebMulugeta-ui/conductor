"""Spans for tasks, parented to the workflow's trace (SPEC §8).

The engine records the trace context of a workflow's start in its history and sends it with every task, so
a worker's spans join the workflow's trace however long ago it started. The engine writes W3C trace context
(``traceparent``/``tracestate``), so it is read with the W3C propagator explicitly, whatever propagators the
application configured globally.

Only the OpenTelemetry API is used: without an SDK installed and configured, every span is a no-op.
"""
from __future__ import annotations

from typing import Mapping

from opentelemetry import trace
from opentelemetry.trace import Span, SpanKind, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

_W3C = TraceContextTextMapPropagator()


def task_span(tracer: trace.Tracer, name: str, trace_context: Mapping[str, str], workflow_id: str, **attributes):
    """A context manager: the span for one task, current while the task runs."""
    parent = _W3C.extract(carrier=dict(trace_context))
    return tracer.start_as_current_span(
        name, context=parent, kind=SpanKind.CONSUMER,
        attributes={"conductor.workflow_id": workflow_id,
                    **{f"conductor.{key}": value for key, value in attributes.items()}})


def mark_failed(span: Span, error: BaseException | None = None, message: str | None = None) -> None:
    """For failures the worker handles (and reports) itself, so they never propagate out of the span."""
    if error is not None:
        span.record_exception(error)
    span.set_status(Status(StatusCode.ERROR, message if message is not None else str(error)))

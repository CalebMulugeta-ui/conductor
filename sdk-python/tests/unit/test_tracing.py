"""Tracing (SPEC §8): each task runs in a span parented to the workflow's trace, which the engine sends with
the task; the client passes the caller's trace on to the engine."""
import json

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from conductor import Client, Worker, activity
from conductor import client as client_module
from conductor.v1 import worker_service_pb2 as pb

TRACE_ID = "0af7651916cd43dd8448eb211c80319c"
PARENT_SPAN_ID = "b7ad6b7169203331"
TRACEPARENT = f"00-{TRACE_ID}-{PARENT_SPAN_ID}-01"


class RecordingStub:
    """Stands in for the gRPC stub: records the reports a worker sends."""

    def __init__(self):
        self.reports = []

    def CompleteActivityTask(self, request, timeout=None):
        self.reports.append(("complete", request))

    def FailActivityTask(self, request, timeout=None):
        self.reports.append(("fail", request))


@activity.defn
def draft(topic):
    return f"draft about {topic}"


@activity.defn
def overloaded(topic):
    raise RuntimeError("LLM overloaded")


@pytest.fixture
def spans():
    return InMemorySpanExporter()


@pytest.fixture
def worker(spans):
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(spans))
    w = Worker("q", activities=[draft, overloaded], target="localhost:1", tracer_provider=provider)
    w._stub = RecordingStub()
    yield w
    w._channel.close()


def activity_task(activity_type, attempt=1, trace_context=None):
    return pb.PollActivityTaskResponse(task_token=b"token", workflow_id="wf-1", activity_type=activity_type,
                                       attempt=attempt, trace_context=trace_context or {})


def test_an_activity_attempt_runs_in_a_span_parented_to_the_workflows_trace(worker, spans):
    worker._execute(activity_task("draft", attempt=2, trace_context={"traceparent": TRACEPARENT}))

    [span] = spans.get_finished_spans()
    assert span.name == "activity draft"
    assert format(span.context.trace_id, "032x") == TRACE_ID
    assert format(span.parent.span_id, "016x") == PARENT_SPAN_ID
    assert span.kind == trace.SpanKind.CONSUMER
    assert span.attributes["conductor.workflow_id"] == "wf-1"
    assert span.attributes["conductor.attempt"] == 2
    assert span.status.status_code != StatusCode.ERROR
    assert worker._stub.reports[0][0] == "complete"


def test_a_failed_attempt_is_an_error_span_with_the_exception(worker, spans):
    worker._execute(activity_task("overloaded", trace_context={"traceparent": TRACEPARENT}))

    [span] = spans.get_finished_spans()
    assert span.status.status_code == StatusCode.ERROR
    assert [e.name for e in span.events] == ["exception"]
    assert worker._stub.reports[0][0] == "fail", "the failure is still reported; tracing changes nothing"


def test_a_task_without_trace_context_starts_its_own_trace(worker, spans):
    worker._execute(activity_task("draft"))  # e.g. a workflow started before tracing existed

    [span] = spans.get_finished_spans()
    assert span.parent is None


def test_the_client_passes_the_callers_trace_to_the_engine(monkeypatch):
    sent = []

    class Response:
        status = 201

        def read(self):
            return json.dumps({"workflowId": "wf-1"}).encode()

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

    def fake_urlopen(request, timeout=None):
        sent.append(request)
        return Response()

    monkeypatch.setattr(client_module.urllib.request, "urlopen", fake_urlopen)
    tracer = TracerProvider().get_tracer("test")

    with tracer.start_as_current_span("caller") as caller:
        Client("http://engine").start_workflow("Research", {"topic": "agents"}, task_queue="q")

    traceparent = sent[0].get_header("Traceparent")  # urllib capitalizes header names
    assert traceparent is not None, "the start request carries the caller's trace context"
    assert format(caller.get_span_context().trace_id, "032x") in traceparent

"""Tracing across languages against a real engine (SPEC §8, M7): a traced Python caller starts a workflow on
the Java engine, and the Python worker's spans for every workflow task and activity attempt land in the
caller's trace, parented to the start span the engine recorded in history."""
from datetime import timedelta

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from conductor import RetryPolicy, activity, workflow

_calls = {"flaky": 0}


@activity.defn
def flaky_draft(topic):
    _calls["flaky"] += 1
    if _calls["flaky"] == 1:
        raise RuntimeError("LLM overloaded")  # attempt 1 fails, attempt 2 succeeds
    return f"draft about {topic}"


@activity.defn
def publish_draft(draft):
    return {"published": draft}


@workflow.defn
class TracedResearch:
    async def run(self, topic):
        draft = await workflow.execute_activity(
            flaky_draft, topic,
            retry_policy=RetryPolicy(initial_interval=timedelta(milliseconds=100), maximum_attempts=3))
        return await workflow.execute_activity(publish_draft, draft)


def test_worker_spans_join_the_trace_of_the_caller_that_started_the_workflow(client, worker, task_queue):
    spans = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(spans))
    _calls["flaky"] = 0
    worker(workflows=[TracedResearch], activities=[flaky_draft, publish_draft], tracer_provider=provider)

    with provider.get_tracer("test").start_as_current_span("caller") as caller:
        workflow_id = client.start_workflow(TracedResearch, "agents", task_queue=task_queue)
    assert client.get_result(workflow_id, timeout=20) == {"published": "draft about agents"}

    trace_id = format(caller.get_span_context().trace_id, "032x")
    # The engine's start span, as stored in history: 00-<trace id>-<span id>-<flags>
    stored = client.history(workflow_id)[0]["attributes"]["traceContext"]["traceparent"]
    _, stored_trace_id, start_span_id, _ = stored.split("-")
    assert stored_trace_id == trace_id, "the engine continued the caller's trace"
    assert start_span_id != format(caller.get_span_context().span_id, "016x"), "the engine added its own spans"

    worker_spans = [s for s in spans.get_finished_spans() if s.name != "caller"]
    assert {format(s.context.trace_id, "032x") for s in worker_spans} == {trace_id}
    assert {format(s.parent.span_id, "016x") for s in worker_spans} == {start_span_id}

    drafts = [s for s in worker_spans if s.name == "activity flaky_draft"]
    assert sorted(s.attributes["conductor.attempt"] for s in drafts) == [1, 2]
    assert [s.status.status_code for s in drafts if s.attributes["conductor.attempt"] == 1] == [StatusCode.ERROR]
    assert len([s for s in worker_spans if s.name == "activity publish_draft"]) == 1
    assert len([s for s in worker_spans if s.name == "workflow TracedResearch"]) == 3, "one per workflow task"

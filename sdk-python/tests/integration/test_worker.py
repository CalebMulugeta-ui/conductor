"""The Python worker end to end against a real engine."""
import threading
import time
from datetime import timedelta

import pytest

from conductor import ActivityError, NonRetryableError, RetryPolicy, WorkflowFailedError, activity, workflow

from conftest import event_types

FAST_RETRY = RetryPolicy(initial_interval=timedelta(milliseconds=100), maximum_attempts=5)


@activity.defn
def shout(text):
    return text.upper()


@activity.defn(name="exclaim")
async def exclaim(text):  # async activities run on an asyncio loop
    return text + "!"


@workflow.defn
class Greeting:
    async def run(self, name):
        loud = await workflow.execute_activity(shout, f"hello {name}")
        return await workflow.execute_activity(exclaim, loud)


def test_sequential_workflow_runs_end_to_end(client, worker, task_queue):
    worker(workflows=[Greeting], activities=[shout, exclaim])

    workflow_id = client.start_workflow(Greeting, "dana", task_queue=task_queue)

    assert client.get_result(workflow_id, timeout=15) == "HELLO DANA!"


@workflow.defn
class FanOut:
    async def run(self, numbers):
        return await workflow.gather(*(workflow.execute_activity(square, n) for n in numbers))


@activity.defn
def square(n):
    time.sleep(0.2)  # long enough that the activities overlap
    return n * n


def test_parallel_activities_run_concurrently_and_results_keep_their_order(client, worker, task_queue):
    worker(workflows=[FanOut], activities=[square])

    workflow_id = client.start_workflow(FanOut, [1, 2, 3, 4], task_queue=task_queue)

    assert client.get_result(workflow_id, timeout=15) == [1, 4, 9, 16]
    types = event_types(client, workflow_id)
    first_completion = types.index("ActivityTaskCompleted")
    assert types[:first_completion].count("ActivityTaskScheduled") == 4, "all four were scheduled up front"


def test_failed_attempts_are_retried_by_the_engine(client, worker, task_queue):
    @activity.defn(name="flaky")
    def flaky():
        if activity.info().attempt < 3:
            raise ConnectionError("upstream hiccup")
        return activity.info().attempt

    @workflow.defn(name="Flaky")
    class FlakyWorkflow:
        async def run(self):
            return await workflow.execute_activity("flaky", retry_policy=FAST_RETRY)

    worker(workflows=[FlakyWorkflow], activities=[flaky])
    workflow_id = client.start_workflow("Flaky", task_queue=task_queue)

    assert client.get_result(workflow_id, timeout=15) == 3


def test_non_retryable_error_reaches_the_workflow_with_its_type(client, worker, task_queue):
    @activity.defn(name="validate")
    def validate(order):
        raise NonRetryableError("InvalidOrder", f"order {order} has no items")

    @workflow.defn(name="Validate")
    class ValidateWorkflow:
        async def run(self, order):
            try:
                await workflow.execute_activity("validate", order, retry_policy=FAST_RETRY)
            except ActivityError as e:
                return {"rejected": e.type}

    worker(workflows=[ValidateWorkflow], activities=[validate])
    workflow_id = client.start_workflow("Validate", 42, task_queue=task_queue)

    assert client.get_result(workflow_id, timeout=15) == {"rejected": "InvalidOrder"}


def test_uncaught_workflow_exception_fails_the_workflow(client, worker, task_queue):
    @workflow.defn(name="Doomed")
    class Doomed:
        async def run(self):
            raise ValueError("cannot continue")

    worker(workflows=[Doomed])
    workflow_id = client.start_workflow("Doomed", task_queue=task_queue)

    with pytest.raises(WorkflowFailedError) as failed:
        client.get_result(workflow_id, timeout=15)
    assert failed.value.failure == {"type": "ValueError", "message": "cannot continue"}


def test_heartbeats_keep_a_long_activity_alive_and_checkpoint_progress_for_retries(client, worker, task_queue):
    @activity.defn(name="crunch")
    def crunch():
        start = (activity.info().heartbeat_details or {}).get("done", 0)
        for step in range(start, 6):
            time.sleep(0.3)  # 1.8s in total: far beyond the 1s heartbeat timeout without heartbeats
            activity.heartbeat({"done": step + 1})
            if step == 2 and activity.info().attempt == 1:
                raise ConnectionError("crashed halfway")
        return {"resumed_from": start, "attempt": activity.info().attempt}

    @workflow.defn(name="Crunch")
    class Crunch:
        async def run(self):
            return await workflow.execute_activity("crunch", heartbeat_timeout=1, start_to_close_timeout=30,
                                                   retry_policy=FAST_RETRY)

    worker(workflows=[Crunch], activities=[crunch])
    workflow_id = client.start_workflow("Crunch", task_queue=task_queue)

    # Attempt 2 resumes from the last checkpoint (3 steps done), not from zero.
    assert client.get_result(workflow_id, timeout=20) == {"resumed_from": 3, "attempt": 2}


def test_signal_and_timeout_end_to_end(client, worker, task_queue):
    @workflow.defn(name="Approve")
    class Approve:
        async def run(self, timeout_s):
            try:
                return {"approved_by": await workflow.wait_for_signal("approve", timeout=timeout_s)}
            except TimeoutError:
                return {"approved_by": None}

    worker(workflows=[Approve])
    approved = client.start_workflow("Approve", 3600, task_queue=task_queue)
    timed_out = client.start_workflow("Approve", 0.3, task_queue=task_queue)
    deadline = time.monotonic() + 10
    while "TimerStarted" not in event_types(client, approved):
        assert time.monotonic() < deadline, "workflow never started waiting"
        time.sleep(0.1)

    assert client.signal(approved, "approve", "dana", idempotency_key="click-1") is True
    assert client.signal(approved, "approve", "dana", idempotency_key="click-1") is False  # retry: no-op

    assert client.get_result(approved, timeout=15) == {"approved_by": "dana"}
    assert "TimerCanceled" in event_types(client, approved)
    assert client.get_result(timed_out, timeout=15) == {"approved_by": None}


def test_graceful_shutdown_lets_running_activities_finish_and_report(client, worker, task_queue):
    started = threading.Event()

    @activity.defn(name="slow")
    def slow():
        started.set()
        time.sleep(1.0)
        return "finished"

    @workflow.defn(name="Slow")
    class Slow:
        async def run(self):
            return await workflow.execute_activity("slow")

    w = worker(workflows=[Slow], activities=[slow])
    workflow_id = client.start_workflow("Slow", task_queue=task_queue)
    assert started.wait(10)

    w.shutdown()  # returns only after the in-flight activity finished and reported

    completions = [e for e in client.history(workflow_id) if e["eventType"] == "ActivityTaskCompleted"]
    assert [(c["attributes"]["result"], c["attributes"]["attempt"]) for c in completions] == [("finished", 1)]

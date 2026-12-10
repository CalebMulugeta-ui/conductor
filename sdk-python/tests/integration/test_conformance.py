"""Cross-language conformance (SPEC §7.4): the scenarios in conformance/scenarios.json, run with the Python SDK.

The Java testkit runs the same file in ConformanceIT. Both must record identical histories, which pins the
parts of the protocol that are easy to get subtly wrong in a second SDK: command order within a task, when a
seq is claimed, how a cancelled timer and a buffered signal look.
"""
import json
import pathlib
import time
from datetime import timedelta

import pytest

from conductor import ActivityError, NonRetryableError, RetryPolicy, Saga, activity, workflow

SPEC = json.loads((pathlib.Path(__file__).parents[3] / "conformance" / "scenarios.json").read_text("utf-8"))
OPTIONS = {"retry_policy": RetryPolicy(initial_interval=timedelta(milliseconds=100), maximum_attempts=3)}


@workflow.defn
class Pipeline:
    async def run(self, topic):
        notes = await workflow.execute_activity("fetch", topic, **OPTIONS)
        return await workflow.execute_activity("summarize", notes, **OPTIONS)


@workflow.defn
class Approval:
    async def run(self, timeout_seconds):
        try:
            approver = await workflow.wait_for_signal("approve", timeout=timeout_seconds)
        except TimeoutError:
            return "timed_out"
        return await workflow.execute_activity("publish", approver, **OPTIONS)


@workflow.defn
class Votes:
    async def run(self):
        return [await workflow.wait_for_signal("vote"), await workflow.wait_for_signal("vote")]


@workflow.defn
class Sleepy:
    async def run(self, seconds):
        await workflow.sleep(seconds)
        return await workflow.execute_activity("wake", seconds, **OPTIONS)


@workflow.defn
class Order:
    async def run(self, order):
        saga = Saga()
        try:
            await workflow.execute_activity("reserve", order, **OPTIONS)
            saga.add_compensation("release", order, **OPTIONS)
            await workflow.execute_activity("charge", order, **OPTIONS)
            saga.add_compensation("refund", order, **OPTIONS)
            return await workflow.execute_activity("ship", order, **OPTIONS)
        except ActivityError as e:
            await saga.compensate()
            raise NonRetryableError("OrderFailed", str(e))


def scripted_activity(activity_type: str, script: dict):
    """An activity that behaves as the scenario's activityContract says."""
    @activity.defn(name=activity_type)
    def run(arg=None):
        attempt = activity.info().attempt
        if "nonRetryable" in script:
            raise NonRetryableError(script["nonRetryable"], f"{activity_type} failed for good")
        if attempt <= script.get("failAttempts", 0):
            raise RuntimeError(f"{activity_type} is flaky (attempt {attempt})")
        return {"by": activity_type, "from": arg}
    return run


ACTIVITY_TYPES = ["fetch", "summarize", "publish", "wake", "reserve", "charge", "ship", "release", "refund"]


def trace(history: list[dict]) -> list[str]:
    """The history in the scenario file's notation (see its description)."""
    activity_type_at = {}
    out = []
    for event in history:
        kind, attrs = event["eventType"], event["attributes"]
        if kind == "ActivityTaskScheduled":
            activity_type_at[event["seq"]] = attrs["activityType"]
            out.append(f"schedule:{attrs['activityType']}")
        elif kind == "ActivityTaskCompleted":
            out.append(f"complete:{activity_type_at[attrs['scheduledSeq']]}#{attrs['attempt']}")
        elif kind == "ActivityTaskFailed":
            out.append(f"fail:{activity_type_at[attrs['scheduledSeq']]}#{attrs['attempt']}:{attrs['failure']['type']}")
        elif kind == "ActivityTaskTimedOut":
            out.append(f"timeout:{activity_type_at[attrs['scheduledSeq']]}:{attrs['timeoutType']}")
        elif kind == "TimerStarted":
            out.append(f"timer:{attrs['duration']}")
        elif kind == "TimerFired":
            out.append("fired")
        elif kind == "TimerCanceled":
            out.append("canceled")
        elif kind == "SignalReceived":
            out.append(f"signal:{attrs['signalName']}")
        elif kind == "WorkflowExecutionCompleted":
            out.append("completed")
        elif kind == "WorkflowExecutionFailed":
            out.append(f"failed:{attrs['failure']['type']}")
    return out


def wait_for_event(client, workflow_id: str, event_type: str, timeout: float = 15) -> None:
    deadline = time.monotonic() + timeout
    while not any(e["eventType"] == event_type for e in client.history(workflow_id)):
        assert time.monotonic() < deadline, f"no {event_type} in {workflow_id} after {timeout}s"
        time.sleep(0.05)


def wait_until_closed(client, workflow_id: str, timeout: float = 20) -> dict:
    deadline = time.monotonic() + timeout
    while (execution := client.describe(workflow_id))["status"] in ("RUNNING",):
        assert time.monotonic() < deadline, f"{workflow_id} still running after {timeout}s"
        time.sleep(0.05)
    return execution


@pytest.mark.parametrize("scenario", SPEC["scenarios"], ids=[s["name"] for s in SPEC["scenarios"]])
def test_conformance(scenario, client, worker, task_queue):
    workflow_id = client.start_workflow(scenario["workflow"], scenario.get("input"), task_queue=task_queue)
    signals = scenario.get("signals", [])
    for s in (s for s in signals if s["when"] == "beforeWorker"):
        client.signal(workflow_id, s["name"], s["payload"])

    scripts = scenario.get("activities", {})
    worker(workflows=[Pipeline, Approval, Votes, Sleepy, Order],
           activities=[scripted_activity(t, scripts.get(t, {})) for t in ACTIVITY_TYPES])
    for s in (s for s in signals if s["when"] == "afterTimerStarted"):
        wait_for_event(client, workflow_id, "TimerStarted")
        client.signal(workflow_id, s["name"], s["payload"])

    execution = wait_until_closed(client, workflow_id)
    assert trace(client.history(workflow_id)) == scenario["trace"]
    if "result" in scenario:
        assert execution["result"] == scenario["result"]

"""The API workflow code uses. Everything here is deterministic: results come from history, never from the
clock, the network or randomness, so a workflow replays identically on any worker after any crash.

    @workflow.defn
    class Research:
        async def run(self, topic):
            draft = await workflow.execute_activity(call_llm, topic, start_to_close_timeout=60)
            try:
                decision = await workflow.wait_for_signal("approve", timeout=timedelta(hours=24))
            except TimeoutError:
                return "discarded"
            ...
"""
from __future__ import annotations

import inspect
from datetime import datetime, timedelta
from typing import Any, Awaitable, Callable

from conductor._replay import WorkflowFuture, WorkflowInfo, _Task, current_runtime
from conductor.common import RetryPolicy, to_timedelta
from conductor.v1 import worker_service_pb2 as pb

__all__ = ["defn", "execute_activity", "sleep", "wait_for_signal", "gather", "info", "now", "WorkflowInfo"]


def defn(cls: type | None = None, *, name: str | None = None):
    """Marks a class as a workflow. It needs an ``async def run(self[, input])``. ``name`` defaults to the class name."""

    def mark(target: type) -> type:
        if not inspect.iscoroutinefunction(getattr(target, "run", None)):
            raise TypeError(f"workflow {target.__name__} needs an 'async def run(self, input)' method")
        target.__conductor_workflow_name__ = name or target.__name__
        return target

    return mark(cls) if cls is not None else mark


def execute_activity(activity: str | Callable, arg: Any = None, *,
                     start_to_close_timeout: timedelta | float = timedelta(seconds=60),
                     heartbeat_timeout: timedelta | float | None = None,
                     schedule_to_close_timeout: timedelta | float | None = None,
                     retry_policy: RetryPolicy | None = None,
                     task_queue: str | None = None) -> WorkflowFuture:
    """Schedules an activity and returns an awaitable for its result.

    The step's seq is claimed at call time, so ``a = execute_activity(x); b = execute_activity(y)`` then
    ``await gather(a, b)`` runs both in parallel with a deterministic numbering.
    Awaiting raises ``ActivityError`` if the activity finally failed (after its retries).
    """
    options = pb.ActivityOptions()
    options.start_to_close_timeout.FromTimedelta(to_timedelta(start_to_close_timeout))
    if heartbeat_timeout is not None:
        options.heartbeat_timeout.FromTimedelta(to_timedelta(heartbeat_timeout))
    if schedule_to_close_timeout is not None:
        options.schedule_to_close_timeout.FromTimedelta(to_timedelta(schedule_to_close_timeout))
    if retry_policy is not None:
        options.retry_policy.CopyFrom(retry_policy.to_proto())
    return current_runtime().schedule_activity(_activity_name(activity), arg, options, task_queue)


def sleep(duration: timedelta | float) -> WorkflowFuture:
    """A durable sleep: a timer in the engine, so it survives worker and engine restarts (SPEC §6.7)."""
    runtime = current_runtime()
    return runtime.start_timer(runtime.claim_seq(), to_timedelta(duration))


async def wait_for_signal(name: str, timeout: timedelta | float | None = None) -> Any:
    """Waits for the next signal called ``name`` and returns its payload.

    Signals are buffered in history, so one sent before the workflow got here is returned immediately. With a
    ``timeout``, raises ``TimeoutError`` if the timeout fires first. "First" means first in history order,
    never in wall-clock order, so every replay agrees (SPEC §6.8). With a timeout, the wait always claims a
    seq for its timer, even when the signal is already there, so later steps' seqs never depend on WHEN the
    signal arrived.
    """
    runtime = current_runtime()
    if timeout is None:
        found, payload = runtime.take_buffered_signal(name)
        return payload if found else await runtime.signal_waiter(name)

    seq = runtime.claim_seq()
    found, payload = runtime.take_buffered_signal(name)
    if found:
        return payload
    timer = runtime.start_timer(seq, to_timedelta(timeout))
    waiter = runtime.signal_waiter(name)
    winner = WorkflowFuture()

    def on_signal(f: WorkflowFuture) -> None:
        winner.set_result(("signal", f.result))

    def on_timeout(_: WorkflowFuture) -> None:
        if not winner.done:
            waiter.cancelled = True  # unregister now, so a later signal is buffered, not consumed by this wait
            winner.set_result(("timeout", None))

    waiter.add_done_callback(on_signal)
    timer.add_done_callback(on_timeout)
    outcome, payload = await winner
    if outcome == "timeout":
        raise TimeoutError(f"no '{name}' signal within {timeout}")
    if not timer.done:
        runtime.cancel_timer(seq)  # the timeout is moot; don't let it wake the workflow later
    return payload


def gather(*awaitables: Awaitable) -> WorkflowFuture:
    """Runs workflow coroutines and futures in parallel; returns their results in argument order.

    Raises the first failure (by resolution order, which is deterministic). Coroutines start in argument order.
    """
    runtime = current_runtime()
    futures = []
    for aw in awaitables:
        if isinstance(aw, WorkflowFuture):
            futures.append(aw)
        elif inspect.iscoroutine(aw):
            futures.append(_Task(runtime, aw).future)
        else:
            raise TypeError(f"workflow.gather accepts workflow futures and coroutines, not {type(aw).__name__}")
    out = WorkflowFuture()
    results: list[Any] = [None] * len(futures)
    remaining = [len(futures)]
    if not futures:
        out.set_result([])

    def collect(index: int):
        def on_done(f: WorkflowFuture) -> None:
            if out.done:
                return
            if f.exception is not None:
                out.set_exception(f.exception)
                return
            results[index] = f.result
            remaining[0] -= 1
            if remaining[0] == 0:
                out.set_result(results)
        return on_done

    for i, f in enumerate(futures):
        f.add_done_callback(collect(i))
    return out


def info() -> WorkflowInfo:
    return current_runtime().info


def now() -> datetime:
    """The time of the current workflow task (its WorkflowTaskStarted event), the same on every replay."""
    return current_runtime().now


def _activity_name(activity: str | Callable) -> str:
    if isinstance(activity, str):
        return activity
    return getattr(activity, "__conductor_activity_name__", activity.__name__)

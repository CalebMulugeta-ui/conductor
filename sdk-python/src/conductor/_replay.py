"""The deterministic replay driver (SPEC §3.1, §6.5, §7).

Workflow code is an ``async def``, but it never runs on asyncio. This module drives the coroutines itself
with ``coroutine.send()``, and the only things workflow code may await are the futures created here
(activities, timers, signals, gather). Nothing is timing-dependent, so replaying a history always takes
the same path.

**Replay happens in rounds.** A round is one past workflow task: first the events that worker had seen
(everything up to its WorkflowTaskStarted) are delivered, in history order, resolving futures; then
every runnable coroutine runs until all are blocked again. The commands produced in a past round must be
exactly the command events recorded after that task's WorkflowTaskCompleted; otherwise the code changed
and replay raises NonDeterminismError. The commands of the last round (the current task) are the output.

Why rounds, rather than applying the whole history at once? With parallel branches (``gather``), the
order in which branches resume decides which seq each next step gets. The original worker saw results
arrive in batches; replay must show them in the same batches, or a branch whose result was already known
would resume earlier than it originally did and claim a different seq.
"""
from __future__ import annotations

import contextvars
import inspect
import json
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from conductor._converter import to_payload
from conductor.errors import ActivityError, NonDeterminismError, NonRetryableError, WorkflowUsageError
from conductor.v1 import worker_service_pb2 as pb

_COMMAND_EVENTS = {"ActivityTaskScheduled", "TimerStarted", "TimerCanceled",
                   "WorkflowExecutionCompleted", "WorkflowExecutionFailed"}

_current: contextvars.ContextVar["_Runtime"] = contextvars.ContextVar("conductor_workflow_runtime")


def current_runtime() -> "_Runtime":
    runtime = _current.get(None)
    if runtime is None:
        raise RuntimeError("not inside workflow code: workflow.* functions only work in a workflow's run()")
    return runtime


@dataclass(frozen=True)
class WorkflowTaskResult:
    """Commands for CompleteWorkflowTask, or a failure for FailWorkflowTask."""
    commands: list[pb.Command]
    failure: pb.Failure | None = None


# ---------------------------------------------------------------------------------------------------------
# Futures and tasks: a tiny, deterministic stand-in for asyncio's.
# ---------------------------------------------------------------------------------------------------------

class WorkflowFuture:
    """Something workflow code awaits. Resolved only by history (or by other workflow futures)."""

    __slots__ = ("done", "result", "exception", "cancelled", "_callbacks")

    def __init__(self) -> None:
        self.done = False
        self.result: Any = None
        self.exception: BaseException | None = None
        self.cancelled = False
        self._callbacks: list[Callable[[WorkflowFuture], None]] = []

    def set_result(self, value: Any) -> None:
        self._finish(value, None)

    def set_exception(self, exception: BaseException) -> None:
        self._finish(None, exception)

    def _finish(self, value: Any, exception: BaseException | None) -> None:
        if self.done:
            return
        self.done, self.result, self.exception = True, value, exception
        callbacks, self._callbacks = self._callbacks, []
        for callback in callbacks:
            callback(self)

    def add_done_callback(self, callback: Callable[[WorkflowFuture], None]) -> None:
        if self.done:
            callback(self)
        else:
            self._callbacks.append(callback)

    def __await__(self):
        if not self.done:
            yield self  # suspend: the driver resumes this coroutine when the future resolves
        if self.exception is not None:
            raise self.exception
        return self.result


class _Task:
    """A coroutine the driver steps. Its future resolves with the coroutine's return value."""

    def __init__(self, runtime: _Runtime, coroutine) -> None:
        self.coroutine = coroutine
        self.future = WorkflowFuture()
        runtime.ready.append(self)


# ---------------------------------------------------------------------------------------------------------
# The runtime: per-workflow-task state that workflow.* functions talk to.
# ---------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class WorkflowInfo:
    workflow_id: str
    workflow_type: str


class _Runtime:
    def __init__(self, workflow_id: str, workflow_type: str) -> None:
        self.info = WorkflowInfo(workflow_id, workflow_type)
        self.ready: deque[_Task] = deque()
        self.commands: list[pb.Command] = []
        self.now = datetime.fromtimestamp(0, timezone.utc)
        self._next_seq = 1
        self._activities: dict[int, WorkflowFuture] = {}
        self._activity_seq_by_scheduled_seq: dict[int, int] = {}
        self._timers: dict[int, WorkflowFuture] = {}
        self._signal_buffer: dict[str, deque[Any]] = defaultdict(deque)
        self._signal_waiters: dict[str, deque[WorkflowFuture]] = defaultdict(deque)
        self.workflow_input: Any = None

    # ---- called by workflow.* ----

    def claim_seq(self) -> int:
        seq = self._next_seq
        self._next_seq += 1
        return seq

    def schedule_activity(self, activity_type: str, arg: Any, options: pb.ActivityOptions | None,
                          task_queue: str | None) -> WorkflowFuture:
        seq = self.claim_seq()
        command = pb.ScheduleActivityCommand(activity_seq=seq, activity_type=activity_type)
        if arg is not None:
            command.input.CopyFrom(to_payload(arg))
        if options is not None:
            command.options.CopyFrom(options)
        if task_queue:
            command.task_queue = task_queue
        self.commands.append(pb.Command(schedule_activity=command))
        future = self._activities[seq] = WorkflowFuture()
        return future

    def start_timer(self, seq: int, duration: timedelta) -> WorkflowFuture:
        if duration <= timedelta(0):
            raise ValueError("timer duration must be positive")
        command = pb.StartTimerCommand(timer_seq=seq)
        command.duration.FromTimedelta(duration)
        self.commands.append(pb.Command(start_timer=command))
        future = self._timers[seq] = WorkflowFuture()
        return future

    def cancel_timer(self, seq: int) -> None:
        self.commands.append(pb.Command(cancel_timer=pb.CancelTimerCommand(timer_seq=seq)))
        self._timers[seq].cancelled = True

    def take_buffered_signal(self, name: str) -> tuple[bool, Any]:
        buffer = self._signal_buffer[name]
        return (True, buffer.popleft()) if buffer else (False, None)

    def signal_waiter(self, name: str) -> WorkflowFuture:
        waiter = WorkflowFuture()
        self._signal_waiters[name].append(waiter)
        return waiter

    # ---- history delivery ----

    def deliver(self, event: pb.HistoryEvent) -> None:
        kind = event.event_type
        if kind == "WorkflowExecutionStarted":
            self.workflow_input = _attrs(event).get("input")
        elif kind == "WorkflowTaskStarted":
            self.now = event.timestamp.ToDatetime(tzinfo=timezone.utc)
        elif kind == "ActivityTaskScheduled":
            self._activity_seq_by_scheduled_seq[event.seq] = _attrs(event)["activitySeq"]
        elif kind in ("ActivityTaskCompleted", "ActivityTaskFailed", "ActivityTaskTimedOut"):
            attrs = _attrs(event)
            future = self._activity_future(attrs["scheduledSeq"])
            if kind == "ActivityTaskCompleted":
                future.set_result(attrs.get("result"))
            elif kind == "ActivityTaskFailed":
                future.set_exception(ActivityError(attrs["failure"]["type"], attrs["failure"]["message"]))
            else:
                future.set_exception(ActivityError("Timeout", attrs["timeoutType"]))
        elif kind == "TimerFired":
            timer = self._timers.get(_attrs(event)["timerSeq"])
            if timer is not None:
                timer.set_result(None)
        elif kind == "SignalReceived":
            attrs = _attrs(event)
            self._dispatch_signal(attrs["signalName"], attrs.get("payload"))

    def _activity_future(self, scheduled_seq: int) -> WorkflowFuture:
        activity_seq = self._activity_seq_by_scheduled_seq.get(scheduled_seq)
        if activity_seq is None or activity_seq not in self._activities:
            raise NonDeterminismError(f"history has an outcome for the activity scheduled at seq {scheduled_seq}, "
                                      "which the workflow code never scheduled")
        return self._activities[activity_seq]

    def _dispatch_signal(self, name: str, payload: Any) -> None:
        """The oldest live waiter gets the signal; with none, it is buffered for a later wait."""
        waiters = self._signal_waiters[name]
        while waiters:
            waiter = waiters.popleft()
            if not waiter.cancelled and not waiter.done:
                waiter.set_result(payload)
                return
        self._signal_buffer[name].append(payload)

    # ---- running coroutines ----

    def run_until_blocked(self) -> None:
        token = _current.set(self)
        try:
            while self.ready:
                self._step(self.ready.popleft())
        finally:
            _current.reset(token)

    def _step(self, task: _Task) -> None:
        try:
            yielded = task.coroutine.send(None)
        except StopIteration as stop:
            task.future.set_result(stop.value)
            return
        except (NonDeterminismError, WorkflowUsageError):
            raise
        except RuntimeError as e:
            if "no running event loop" in str(e):
                raise _usage_error() from e
            task.future.set_exception(e)
            return
        except BaseException as e:  # noqa: BLE001 - an exception in workflow code fails that task's future
            task.future.set_exception(e)
            return
        if not isinstance(yielded, WorkflowFuture):
            raise _usage_error()
        yielded.add_done_callback(lambda _: self.ready.append(task))


def _usage_error() -> WorkflowUsageError:
    return WorkflowUsageError("workflow code awaited something that is not a Conductor awaitable (asyncio, network "
                              "I/O, ...), which replay can't make deterministic. Use workflow.sleep, "
                              "workflow.execute_activity, workflow.wait_for_signal or workflow.gather.")


# ---------------------------------------------------------------------------------------------------------
# Running one workflow task.
# ---------------------------------------------------------------------------------------------------------

def run_workflow_task(workflow_cls: type, workflow_id: str, history: list[pb.HistoryEvent]) -> WorkflowTaskResult:
    """Replays ``history`` (ending with the current WorkflowTaskStarted) and returns this task's commands."""
    if not history or history[-1].event_type != "WorkflowTaskStarted":
        raise ValueError("a workflow task's history must end with its WorkflowTaskStarted event")
    workflow_type = getattr(workflow_cls, "__conductor_workflow_name__", workflow_cls.__name__)
    runtime = _Runtime(workflow_id, workflow_type)
    try:
        return WorkflowTaskResult(_replay(workflow_cls, runtime, history))
    except NonDeterminismError as e:
        return WorkflowTaskResult([], _failure("NonDeterminismError", str(e), non_retryable=True))
    except WorkflowUsageError as e:
        return WorkflowTaskResult([], _failure("WorkflowUsageError", str(e), non_retryable=True))


def _replay(workflow_cls: type, runtime: _Runtime, history: list[pb.HistoryEvent]) -> list[pb.Command]:
    completions = {_attrs(e)["startedSeq"]: i for i, e in enumerate(history) if e.event_type == "WorkflowTaskCompleted"}
    last = len(history) - 1
    # A round per workflow task that completed (its commands are in history), plus the current one.
    # Tasks that failed or timed out produced no commands; their events simply reach the next round.
    boundaries = [i for i, e in enumerate(history)
                  if e.event_type == "WorkflowTaskStarted" and (e.seq in completions or i == last)]

    root: _Task | None = None
    closed = False
    position = 0
    for boundary in boundaries:
        for event in history[position:boundary + 1]:
            runtime.deliver(event)
        position = boundary + 1
        runtime.commands = []
        if root is None:
            root = _Task(runtime, _start(workflow_cls, runtime.workflow_input))
        runtime.run_until_blocked()
        if root.future.done and not closed:
            runtime.commands.append(_terminal_command(root.future))
            closed = True
        if boundary == last:
            return runtime.commands
        _require_same_commands(runtime.commands, history, completions[history[boundary].seq])
    raise AssertionError("unreachable: the last event is always a boundary")


def _start(workflow_cls: type, workflow_input: Any):
    instance = workflow_cls()
    run = instance.run
    if not inspect.iscoroutinefunction(run):
        raise TypeError(f"{workflow_cls.__name__}.run must be an async def")
    takes_input = len(inspect.signature(run).parameters) > 0
    return run(workflow_input) if takes_input else run()


def _terminal_command(root: WorkflowFuture) -> pb.Command:
    if root.exception is None:
        return pb.Command(complete_workflow=pb.CompleteWorkflowCommand(result=to_payload(root.result)))
    e = root.exception
    # An explicit type is portable across SDKs; a class name is not.
    failure_type = e.type if isinstance(e, NonRetryableError) else type(e).__name__
    return pb.Command(fail_workflow=pb.FailWorkflowCommand(failure=_failure(failure_type, str(e))))


def _require_same_commands(produced: list[pb.Command], history: list[pb.HistoryEvent], completed_index: int) -> None:
    recorded = []
    for event in history[completed_index + 1:]:
        if event.event_type not in _COMMAND_EVENTS:
            break
        recorded.append(_describe_event(event))
    completed_seq = history[completed_index].seq
    replayed = [_describe_command(c) for c in produced if not _lost_cancel_race(c, history, completed_seq)]
    if replayed != recorded:
        raise NonDeterminismError(f"workflow task completed at seq {completed_seq}: history recorded {recorded} "
                                  f"but the workflow code now produces {replayed}")


def _lost_cancel_race(command: pb.Command, history: list[pb.HistoryEvent], completed_seq: int) -> bool:
    """A CancelTimer for a timer that fired before the task completed was dropped by the engine (SPEC §5.2)."""
    if command.WhichOneof("command") != "cancel_timer":
        return False
    seq = command.cancel_timer.timer_seq
    return any(e.event_type == "TimerFired" and e.seq < completed_seq and _attrs(e)["timerSeq"] == seq
               for e in history)


def _describe_command(c: pb.Command) -> str:
    kind = c.WhichOneof("command")
    if kind == "schedule_activity":
        return f"activity {c.schedule_activity.activity_seq} {c.schedule_activity.activity_type}"
    if kind == "start_timer":
        return f"start timer {c.start_timer.timer_seq}"
    if kind == "cancel_timer":
        return f"cancel timer {c.cancel_timer.timer_seq}"
    if kind == "complete_workflow":
        return "complete workflow"
    return "fail workflow"


def _describe_event(e: pb.HistoryEvent) -> str:
    attrs = _attrs(e)
    return {
        "ActivityTaskScheduled": lambda: f"activity {attrs.get('activitySeq')} {attrs.get('activityType')}",
        "TimerStarted": lambda: f"start timer {attrs.get('timerSeq')}",
        "TimerCanceled": lambda: f"cancel timer {attrs.get('timerSeq')}",
        "WorkflowExecutionCompleted": lambda: "complete workflow",
        "WorkflowExecutionFailed": lambda: "fail workflow",
    }[e.event_type]()


def _failure(type_: str, message: str, non_retryable: bool = False) -> pb.Failure:
    return pb.Failure(type=type_, message=message, non_retryable=non_retryable)


def _attrs(event: pb.HistoryEvent) -> dict:
    return json.loads(event.attributes_json) if event.attributes_json else {}

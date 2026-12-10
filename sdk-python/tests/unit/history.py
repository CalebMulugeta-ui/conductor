"""Builds worker-protocol histories by hand, the way the engine would record them."""
import json

from conductor.v1 import worker_service_pb2 as pb


class History:
    def __init__(self):
        self.events: list[pb.HistoryEvent] = []
        self._last_started = 0
        self._scheduled_by_activity_seq: dict[int, int] = {}

    def _add(self, event_type: str, attrs: dict) -> "History":
        event = pb.HistoryEvent(seq=len(self.events) + 1, event_type=event_type, attributes_json=json.dumps(attrs))
        event.timestamp.FromSeconds(1_800_000_000 + len(self.events))
        self.events.append(event)
        return self

    @property
    def last_seq(self) -> int:
        return len(self.events)

    # ---- workflow lifecycle ----
    def begin(self, input=None) -> "History":
        return self._add("WorkflowExecutionStarted", {"workflowType": "W", "taskQueue": "q", "input": input})

    def start(self, input=None) -> "History":
        return self.begin(input).task()

    def task(self) -> "History":
        """WorkflowTaskScheduled + WorkflowTaskStarted."""
        self._add("WorkflowTaskScheduled", {})
        self._add("WorkflowTaskStarted", {"scheduledSeq": self.last_seq, "workerIdentity": "w"})
        self._last_started = self.last_seq
        return self

    def completed(self) -> "History":
        return self._add("WorkflowTaskCompleted",
                         {"scheduledSeq": self._last_started - 1, "startedSeq": self._last_started})

    def task_failed(self) -> "History":
        return self._add("WorkflowTaskFailed", {"scheduledSeq": self._last_started - 1, "startedSeq": self._last_started,
                                                "failure": {"type": "Boom", "message": "boom"}})

    def wf_completed(self, result) -> "History":
        return self._add("WorkflowExecutionCompleted", {"result": result})

    def wf_failed(self, type_: str, message: str) -> "History":
        return self._add("WorkflowExecutionFailed", {"failure": {"type": type_, "message": message}})

    # ---- activities ----
    def activity(self, seq: int, activity_type: str) -> "History":
        self._add("ActivityTaskScheduled", {"activitySeq": seq, "activityType": activity_type, "taskQueue": "q"})
        self._scheduled_by_activity_seq[seq] = self.last_seq
        return self

    def done(self, seq: int, result, attempt: int = 1) -> "History":
        return self._add("ActivityTaskCompleted", {"scheduledSeq": self._scheduled_by_activity_seq[seq],
                                                   "result": result, "attempt": attempt})

    def act_failed(self, seq: int, type_: str, message: str) -> "History":
        return self._add("ActivityTaskFailed", {"scheduledSeq": self._scheduled_by_activity_seq[seq],
                                                "failure": {"type": type_, "message": message}, "attempt": 3})

    # ---- timers and signals ----
    def timer(self, seq: int, iso_duration: str = "PT1H") -> "History":
        return self._add("TimerStarted", {"timerSeq": seq, "duration": iso_duration})

    def fired(self, seq: int) -> "History":
        return self._add("TimerFired", {"timerSeq": seq})

    def canceled(self, seq: int) -> "History":
        return self._add("TimerCanceled", {"timerSeq": seq})

    def signal(self, name: str, payload=None) -> "History":
        return self._add("SignalReceived", {"signalName": name, "payload": payload, "requestId": None})


def describe(command: pb.Command) -> str:
    """A compact, readable form of a command for assertions."""
    kind = command.WhichOneof("command")
    if kind == "schedule_activity":
        c = command.schedule_activity
        return f"activity {c.activity_seq} {c.activity_type} {c.input.data.decode()}".rstrip()
    if kind == "start_timer":
        return f"start timer {command.start_timer.timer_seq} {command.start_timer.duration.ToTimedelta().total_seconds():g}s"
    if kind == "cancel_timer":
        return f"cancel timer {command.cancel_timer.timer_seq}"
    if kind == "complete_workflow":
        return f"complete {command.complete_workflow.result.data.decode()}".rstrip()
    if kind == "fail_workflow":
        f = command.fail_workflow.failure
        return f"fail {f.type}: {f.message}"
    raise AssertionError(kind)

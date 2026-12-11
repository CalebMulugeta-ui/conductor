"""The worker: polls the engine for workflow and activity tasks and runs them (SPEC §5.2, §7).

    worker = Worker("research-agent", workflows=[Research], activities=[call_llm, publish])
    worker.run()   # blocks; Ctrl+C (or worker.shutdown()) stops it gracefully

Each workflow task and each activity attempt runs in an OpenTelemetry span that joins the workflow's trace
(SPEC §8). Spans go to ``tracer_provider`` if given, else to the globally configured one (a no-op if none).
"""
from __future__ import annotations

import asyncio
import inspect
import logging
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Any, Callable, Iterable

import grpc
from opentelemetry import trace

from conductor import activity as activity_api
from conductor._converter import from_payload, to_payload
from conductor._tracing import mark_failed, task_span
from conductor._replay import run_workflow_task
from conductor.errors import NonRetryableError
from conductor.v1 import worker_service_pb2 as pb
from conductor.v1 import worker_service_pb2_grpc as rpc

log = logging.getLogger("conductor.worker")

# Must exceed the engine's long-poll timeout (30s by default), or every idle poll would end in an error.
_POLL_DEADLINE_S = 60
_CALL_DEADLINE_S = 10
# A report (Complete/Fail) that hits UNAVAILABLE, e.g. an engine restart, is retried this long. Safe because
# reports are fenced: if an earlier try committed, the retry gets FAILED_PRECONDITION and is dropped.
_REPORT_RETRY_WINDOW_S = 30

_CHANNEL_OPTIONS = [
    # gRPC's default reconnect backoff grows to 2 minutes, which would leave a worker idle long after an
    # engine restart. Workflow engines restart; reconnect quickly.
    ("grpc.initial_reconnect_backoff_ms", 200),
    ("grpc.min_reconnect_backoff_ms", 200),
    ("grpc.max_reconnect_backoff_ms", 2000),
]


class Worker:
    def __init__(self, task_queue: str, *, workflows: Iterable[type] = (), activities: Iterable[Callable] = (),
                 target: str = "localhost:9090", max_concurrent_activities: int = 10,
                 workflow_pollers: int = 1, activity_pollers: int = 2, identity: str | None = None,
                 tracer_provider: trace.TracerProvider | None = None) -> None:
        self.task_queue = task_queue
        self.identity = identity or f"py-{socket.gethostname()}-{threading.get_native_id()}"
        self._workflows = {getattr(w, "__conductor_workflow_name__", w.__name__): w for w in workflows}
        self._activities = {getattr(a, "__conductor_activity_name__", a.__name__): a for a in activities}
        self._channel = grpc.insecure_channel(target, options=_CHANNEL_OPTIONS)
        self._stub = rpc.WorkerServiceStub(self._channel)
        self._stopping = threading.Event()
        self._slots = threading.BoundedSemaphore(max_concurrent_activities)
        self._executor = ThreadPoolExecutor(max_concurrent_activities, thread_name_prefix="activity")
        self._polls: set[grpc.Future] = set()
        self._polls_lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self._pollers = (workflow_pollers if self._workflows else 0, activity_pollers if self._activities else 0)
        self._tracer = trace.get_tracer("conductor.worker", tracer_provider=tracer_provider)

    # ------------------------------------------------------------------------------------------------ lifecycle

    def start(self) -> "Worker":
        workflow_pollers, activity_pollers = self._pollers
        for i in range(workflow_pollers):
            self._spawn(self._workflow_loop, f"workflow-poller-{i}")
        for i in range(activity_pollers):
            self._spawn(self._activity_loop, f"activity-poller-{i}")
        log.info("worker %s polling task queue %r", self.identity, self.task_queue)
        return self

    def run(self) -> None:
        """Starts and blocks until shutdown; Ctrl+C triggers a graceful shutdown."""
        self.start()
        try:
            while not self._stopping.wait(0.5):
                pass
        except KeyboardInterrupt:
            pass
        finally:
            self.shutdown()

    def shutdown(self, timeout: float = 30) -> None:
        """Stops polling, lets in-flight activities finish and report their results, then disconnects."""
        if self._stopping.is_set() and not self._threads:
            return
        self._stopping.set()
        with self._polls_lock:
            for poll in self._polls:
                poll.cancel()  # a waiting long poll would otherwise hold shutdown for up to 30s
        for thread in self._threads:
            thread.join(timeout)
        self._executor.shutdown(wait=True)
        self._threads.clear()
        self._channel.close()
        log.info("worker %s stopped", self.identity)

    def __enter__(self) -> "Worker":
        return self.start()

    def __exit__(self, *_) -> None:
        self.shutdown()

    def _spawn(self, target: Callable[[], None], name: str) -> None:
        thread = threading.Thread(target=self._guard(target), name=name, daemon=True)
        self._threads.append(thread)
        thread.start()

    def _guard(self, loop: Callable[[], None]) -> Callable[[], None]:
        def run() -> None:
            while not self._stopping.is_set():
                try:
                    loop()
                except grpc.RpcError as e:
                    if self._stopping.is_set():
                        return
                    log.warning("%s: %s (retrying)", threading.current_thread().name, _describe(e))
                    self._stopping.wait(0.5)
                except Exception:  # noqa: BLE001 - a poller must never die silently
                    log.exception("%s crashed; restarting it", threading.current_thread().name)
                    self._stopping.wait(0.5)
        return run

    def _long_poll(self, method, request):
        """A cancellable long poll: shutdown() cancels it instead of waiting for it to time out."""
        future = method.future(request, timeout=_POLL_DEADLINE_S)
        with self._polls_lock:
            self._polls.add(future)
        try:
            return future.result()
        except grpc.FutureCancelledError:
            return None
        finally:
            with self._polls_lock:
                self._polls.discard(future)

    # ------------------------------------------------------------------------------------------ workflow tasks

    def _workflow_loop(self) -> None:
        task = self._long_poll(self._stub.PollWorkflowTask,
                               pb.PollWorkflowTaskRequest(task_queue=self.task_queue, worker_identity=self.identity))
        if task is None or not task.task_token:
            return  # empty poll or shutdown
        with task_span(self._tracer, f"workflow {task.workflow_type}", task.trace_context, task.workflow_id) as span:
            self._handle_workflow_task(task, span)

    def _handle_workflow_task(self, task: pb.PollWorkflowTaskResponse, span: trace.Span) -> None:
        workflow_cls = self._workflows.get(task.workflow_type)
        if workflow_cls is None:
            failure = pb.Failure(type="UnknownWorkflowType", message=task.workflow_type)
            mark_failed(span, message=f"unknown workflow type {task.workflow_type}")
            self._report(lambda: self._stub.FailWorkflowTask(
                pb.FailWorkflowTaskRequest(task_token=task.task_token, failure=failure), timeout=_CALL_DEADLINE_S))
            return
        result = run_workflow_task(workflow_cls, task.workflow_id, list(task.history))
        if result.failure is not None:
            log.error("workflow task of %s failed: %s: %s", task.workflow_id, result.failure.type, result.failure.message)
            mark_failed(span, message=f"{result.failure.type}: {result.failure.message}")
            self._report(lambda: self._stub.FailWorkflowTask(
                pb.FailWorkflowTaskRequest(task_token=task.task_token, failure=result.failure), timeout=_CALL_DEADLINE_S))
        else:
            self._report(lambda: self._stub.CompleteWorkflowTask(
                pb.CompleteWorkflowTaskRequest(task_token=task.task_token, commands=result.commands),
                timeout=_CALL_DEADLINE_S))

    # ------------------------------------------------------------------------------------------ activity tasks

    def _activity_loop(self) -> None:
        # Take a concurrency slot BEFORE polling: a busy worker stops asking for work (back-pressure)
        # instead of leasing tasks it can't start, whose leases would tick away in a local queue.
        while not self._slots.acquire(timeout=0.5):
            if self._stopping.is_set():
                return
        try:
            task = self._long_poll(self._stub.PollActivityTask,
                                   pb.PollActivityTaskRequest(task_queue=self.task_queue, worker_identity=self.identity))
        except BaseException:
            self._slots.release()
            raise
        if task is None or not task.task_token:
            self._slots.release()
            return
        try:
            self._executor.submit(self._run_activity, task)
        except RuntimeError:  # executor already shut down; the lease will expire and the task be retried
            self._slots.release()

    def _run_activity(self, task: pb.PollActivityTaskResponse) -> None:
        try:
            self._execute(task)
        finally:
            self._slots.release()

    def _execute(self, task: pb.PollActivityTaskResponse) -> None:
        with task_span(self._tracer, f"activity {task.activity_type}", task.trace_context, task.workflow_id,
                       attempt=task.attempt) as span:
            self._execute_in_span(task, span)

    def _execute_in_span(self, task: pb.PollActivityTaskResponse, span: trace.Span) -> None:
        token = task.task_token
        fn = self._activities.get(task.activity_type)
        info = activity_api.ActivityInfo(
            workflow_id=task.workflow_id, activity_type=task.activity_type, attempt=task.attempt,
            idempotency_key=task.idempotency_key, heartbeat_details=from_payload(task.heartbeat_details))
        heartbeat_timeout = task.heartbeat_timeout.ToTimedelta() if task.HasField("heartbeat_timeout") else None
        context = activity_api._Context(info, _Heartbeater(self._stub, token, heartbeat_timeout))
        context_token = activity_api._current.set(context)
        try:
            if fn is None:
                raise NonRetryableError("UnknownActivityType", task.activity_type)
            result = _call(fn, from_payload(task.input))
        except activity_api.LeaseLostError:
            span.set_attribute("conductor.lease_lost", True)
            log.info("activity %s of %s lost its lease; dropping the result", task.activity_type, task.workflow_id)
            return
        except NonRetryableError as e:
            mark_failed(span, e)
            self._fail_activity(token, e.type, str(e), non_retryable=True)
            return
        except Exception as e:  # noqa: BLE001 - any activity error is reported; the engine decides on retry
            mark_failed(span, e)
            self._fail_activity(token, type(e).__name__, str(e), non_retryable=False)
            return
        finally:
            activity_api._current.reset(context_token)
        self._report(lambda: self._stub.CompleteActivityTask(
            pb.CompleteActivityTaskRequest(task_token=token, result=to_payload(result)), timeout=_CALL_DEADLINE_S))

    def _fail_activity(self, token: bytes, type_: str, message: str, non_retryable: bool) -> None:
        failure = pb.Failure(type=type_, message=message, non_retryable=non_retryable)
        self._report(lambda: self._stub.FailActivityTask(
            pb.FailActivityTaskRequest(task_token=token, failure=failure), timeout=_CALL_DEADLINE_S))

    # ------------------------------------------------------------------------------------------------- reports

    def _report(self, call: Callable[[], Any]) -> None:
        deadline = time.monotonic() + _REPORT_RETRY_WINDOW_S
        while True:
            try:
                call()
                return
            except grpc.RpcError as e:
                code = e.code()
                if code in (grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.NOT_FOUND):
                    log.info("report rejected (%s): the lease was lost; dropping it", code.name)
                    return
                if code != grpc.StatusCode.UNAVAILABLE or time.monotonic() > deadline:
                    raise
                time.sleep(0.2)


class _Heartbeater:
    """Sends heartbeats for one activity attempt, throttled to one call per quarter heartbeat timeout."""

    def __init__(self, stub: rpc.WorkerServiceStub, token: bytes, heartbeat_timeout: timedelta | None) -> None:
        self._stub = stub
        self._token = token
        self._min_interval = heartbeat_timeout.total_seconds() / 4 if heartbeat_timeout else 0
        self._last_sent = 0.0

    def __call__(self, details: Any) -> None:
        now = time.monotonic()
        if now - self._last_sent < self._min_interval:
            return
        request = pb.RecordActivityHeartbeatRequest(task_token=self._token)
        if details is not None:
            request.details.CopyFrom(to_payload(details))
        try:
            self._stub.RecordActivityHeartbeat(request, timeout=_CALL_DEADLINE_S)
            self._last_sent = now
        except grpc.RpcError as e:
            if e.code() in (grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.NOT_FOUND):
                raise activity_api.LeaseLostError(_describe(e)) from e
            log.warning("heartbeat failed: %s", _describe(e))  # best effort: the next one may get through


def _call(fn: Callable, arg: Any) -> Any:
    takes_input = len(inspect.signature(fn).parameters) > 0
    if inspect.iscoroutinefunction(fn):
        return asyncio.run(fn(arg) if takes_input else fn())
    return fn(arg) if takes_input else fn()


def _describe(e: grpc.RpcError) -> str:
    return f"{e.code().name}: {e.details()}" if hasattr(e, "code") else str(e)

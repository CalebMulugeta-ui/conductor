"""A thin client for the engine's public REST API (SPEC §5.1). Standard library, plus the OpenTelemetry API to
pass the caller's trace context on (so a traced application's trace continues into the workflow, SPEC §8)."""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

from opentelemetry import propagate

__all__ = ["Client", "ConductorError", "WorkflowFailedError"]


class ConductorError(Exception):
    """The API returned an error (an RFC 9457 problem detail)."""

    def __init__(self, status: int, title: str, detail: str):
        super().__init__(f"{status} {title}: {detail}")
        self.status, self.title, self.detail = status, title, detail


class WorkflowFailedError(Exception):
    def __init__(self, workflow_id: str, failure: dict):
        super().__init__(f"workflow {workflow_id} failed: {failure.get('type')}: {failure.get('message')}")
        self.workflow_id, self.failure = workflow_id, failure


class Client:
    def __init__(self, base_url: str = "http://localhost:8080", timeout: float = 10) -> None:
        self._base = base_url.rstrip("/") + "/api/v1"
        self._timeout = timeout

    def start_workflow(self, workflow: str | type, input: Any = None, *, task_queue: str,
                       workflow_id: str | None = None) -> str:
        """Starts a workflow and returns its id. Idempotent on ``workflow_id``: retrying a start is safe."""
        workflow_type = workflow if isinstance(workflow, str) else getattr(
            workflow, "__conductor_workflow_name__", workflow.__name__)
        body = {"workflowId": workflow_id or str(uuid.uuid4()), "workflowType": workflow_type,
                "taskQueue": task_queue, "input": input}
        return self._request("POST", "/workflows", body)["workflowId"]

    def describe(self, workflow_id: str) -> dict:
        return self._request("GET", f"/workflows/{workflow_id}")

    def history(self, workflow_id: str) -> list[dict]:
        return self._request("GET", f"/workflows/{workflow_id}/history")["events"]

    def signal(self, workflow_id: str, name: str, payload: Any = None, *, idempotency_key: str | None = None) -> bool:
        """Sends a signal. Returns True if recorded, False if a retry with the same idempotency key."""
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key else {}
        status, _ = self._send("POST", f"/workflows/{workflow_id}/signals/{name}", payload, headers)
        return status == 202

    def get_result(self, workflow_id: str, timeout: float = 60, poll_interval: float = 0.2) -> Any:
        """Waits for the workflow to close; returns its result or raises WorkflowFailedError."""
        deadline = time.monotonic() + timeout
        while True:
            execution = self.describe(workflow_id)
            if execution["status"] == "COMPLETED":
                return execution.get("result")
            if execution["status"] == "FAILED":
                raise WorkflowFailedError(workflow_id, execution.get("failure") or {})
            if time.monotonic() > deadline:
                raise TimeoutError(f"workflow {workflow_id} still {execution['status']} after {timeout}s")
            time.sleep(poll_interval)

    def _request(self, method: str, path: str, body: Any = None) -> Any:
        return self._send(method, path, body, {})[1]

    def _send(self, method: str, path: str, body: Any, headers: dict) -> tuple[int, Any]:
        data = None if body is None else json.dumps(body).encode()
        trace_headers: dict[str, str] = {}
        propagate.inject(trace_headers)  # the current span's context (W3C traceparent), if there is one
        request = urllib.request.Request(self._base + path, data=data, method=method,
                                         headers={"Content-Type": "application/json", **trace_headers, **headers})
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as response:
                raw = response.read()
                return response.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            problem = json.loads(e.read() or b"{}")
            raise ConductorError(e.code, problem.get("title", e.reason), problem.get("detail", "")) from None

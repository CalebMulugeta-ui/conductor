# Conductor Python SDK

Write durable workflows as ordinary `async` Python. The engine records every step in an event history; if a
worker dies, another one replays that history and continues from the last recorded step.

## Install (development)

```powershell
cd sdk-python
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

## Quickstart

```python
from datetime import timedelta
from conductor import Client, RetryPolicy, Worker, activity, workflow

@activity.defn
def fetch(url: str) -> str:            # real work: I/O, LLM calls. May run more than once.
    ...

@workflow.defn
class Summarize:                       # orchestration only: must be deterministic
    async def run(self, url: str):
        page = await workflow.execute_activity(fetch, url, retry_policy=RetryPolicy(maximum_attempts=5))
        try:
            await workflow.wait_for_signal("go", timeout=timedelta(hours=1))
        except TimeoutError:
            return "nobody said go"
        return len(page)

Worker("demo", workflows=[Summarize], activities=[fetch]).run()      # in one process
Client().start_workflow(Summarize, "https://example.com", task_queue="demo")  # from anywhere
```

The API: `workflow.execute_activity`, `sleep`, `wait_for_signal`, `gather`, `info`, `now`;
`activity.heartbeat`, `info`; `Saga`; errors `ActivityError`, `NonRetryableError`, `CompensationError`.

## Rules for workflow code

Workflow code runs again on every replay, so it must make the same decisions each time:

- Do I/O, randomness and anything time-based **in activities**. Use `workflow.now()` for the current time,
  and `workflow.sleep()` instead of `asyncio.sleep()`.
- Don't await asyncio objects inside a workflow. The SDK drives the coroutine itself, and awaiting
  `asyncio` fails the workflow task with `WorkflowUsageError`.
- Changing workflow code while executions are in flight can break replay. The SDK detects it
  (`NonDeterminismError`) and fails the workflow task rather than continuing down a different path.

## Tests

```powershell
pytest tests/unit            # replay driver against hand-built histories: no engine needed
pytest                       # + integration tests against the engine from docker compose (see the root README)
```

Integration tests skip when no engine is reachable, unless `CONDUCTOR_REQUIRE_ENGINE=1` (CI).
`tests/integration/test_conformance.py` runs the shared scenarios in `../conformance/` that the Java testkit
also runs, so both SDKs must record identical histories.

## Demo

`examples/research_agent/` is an AI research agent with human approval, crash recovery and a saga. See
its README.

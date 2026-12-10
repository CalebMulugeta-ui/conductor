# Research agent demo

An AI research agent with a human approval step, built on Conductor:

```
draft_report (LLM, ~3s, heartbeats)  ->  wait for "review" signal (24h)  ->  publish  ->  notify
                                                │ reject / timeout                    │ notify fails for good
                                                └─> done, nothing published           └─> saga: unpublish
```

What it shows:

- **Crash in the middle of the LLM call.** Kill the worker while it drafts. After the 2s heartbeat timeout
  the engine retries on whichever worker is alive, and the mock LLM resumes from its last heartbeat
  checkpoint (the sections it already wrote), not from zero.
- **A day-long wait costs nothing.** While it waits for approval, no process holds the workflow. Kill every
  worker, approve, start a worker: it rebuilds the workflow from history and carries on **without calling the
  LLM again**. The draft comes from the recorded result.
- **Compensation.** If `notify` fails for good after `publish` succeeded, a saga takes the publication down.

All of this is covered by `tests/integration/test_research_agent.py`.

## Run it

Requires Docker, JDK 21 (to build the engine jar) and the SDK venv (see `sdk-python/README`). From the repo root:

```bash
./mvnw clean package -DskipTests
docker compose -f deploy/docker-compose.yml --profile engine up -d --build --wait
```

Start a worker (from `sdk-python/`, venv active):

```bash
python -m examples.research_agent            # mock LLM: free and deterministic
```

In a second terminal (Git Bash; in PowerShell use `curl.exe` and escape the inner quotes), start a request:

```bash
curl -s -X POST localhost:8080/api/v1/workflows -H 'Content-Type: application/json' \
  -d '{"workflowId": "brief-1", "workflowType": "ResearchAgent", "taskQueue": "research",
       "input": {"topic": "durable execution for AI agents"}}'
```

Now **kill the worker** (Ctrl+C or close the terminal) while it logs sections, then start it again. Watch
`demo-output/llm-calls.log`: attempt 2 continues from the last checkpointed section.

Once the draft is done, the workflow waits. Look at its history; the last event is a `TimerStarted` for
the 24h review deadline:

```bash
curl -s localhost:8080/api/v1/workflows/brief-1/history
```

Approve it. You can stop the worker first and start it again afterwards; the signal is just an event in
history. The `Idempotency-Key` makes a retried click harmless: the second request returns `200` instead of
`202` and records nothing.

```bash
curl -s -i -X POST localhost:8080/api/v1/workflows/brief-1/signals/review \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: click-1' \
  -d '{"approved": true, "reviewer": "dana"}'

curl -s localhost:8080/api/v1/workflows/brief-1     # status COMPLETED, result.location -> demo-output/brief-1.md
```

Reject instead with `{"approved": false, "reviewer": "dana", "notes": "needs sources"}`. To see the saga
undo a publication, run the worker with `--fail-notify`.

## Using the real Claude API (costs money)

`--llm claude` replaces the mock with one streaming request to Claude (`claude-opus-5-5`). It is opt-in
because every run is billed. Install the extra and sign in:

```bash
pip install -e ".[claude]"
ant auth login            # or set ANTHROPIC_API_KEY
python -m examples.research_agent --llm claude
```

How the activity handles the API:

- A partial LLM response can't be resumed, so there is no checkpoint: a retry restarts the request. A
  background thread heartbeats while the request is open, so the engine still notices a dead worker
  within 2s.
- Bad requests and auth errors fail the activity for good (`NonRetryableError`). Retrying won't fix them.
  Rate limits, 5xx and network errors stay retryable: the SDK retries twice, then the engine's retry policy
  (5 attempts, exponential backoff) takes over.
- `fallbacks="default"` re-runs a request that a safety classifier declines on Anthropic's recommended
  fallback model. If the whole chain declines, the activity fails with `LLMRefused`.

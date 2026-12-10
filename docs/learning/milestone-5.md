# Milestone 5: Python SDK and the AI research-agent demo

## What was built

Through M4 the only worker SDK was the Java testkit. M5 adds a second, real SDK in a second language. That proves the gRPC protocol is a real contract and not a Java implementation detail. The demo is the use case this engine exists for: an LLM agent with a slow, flaky model call and a human in the loop.

**`sdk-python/` (package `conductor`, Python 3.11+)**
- `workflow`: `defn`, `execute_activity`, `sleep`, `wait_for_signal(name, timeout)` (raises `TimeoutError`), `gather`, `info`, `now`.
- `activity`: `defn`, `heartbeat(details)`, `info()` with attempt, idempotency key and the last heartbeat checkpoint.
- `Saga`, plus the errors `ActivityError`, `NonRetryableError`, `CompensationError`, `NonDeterminismError` and `WorkflowUsageError`.
- `_replay.py`, the **replay driver**: it runs workflow coroutines without asyncio, in rounds, checking each round's commands against history (design choices 1 and 2).
- `Worker`: poll threads, a concurrency slot taken before each activity poll, cancellable long polls, graceful shutdown, throttled heartbeats, result reporting that survives an engine restart.
- `Client`: stdlib-only REST wrapper.
- gRPC stubs generated from `conductor-proto` by `scripts/gen_proto.py`.

**`conformance/scenarios.json`**: seven scenarios with their expected history traces. The Java testkit (`ConformanceIT`) and the Python SDK (`test_conformance.py`) must both match them exactly.

**`examples/research_agent/`**:
- The workflow: `draft_report` (LLM) → wait for a `review` signal (24h) → `publish` → `notify`. If `notify` fails, a saga runs `unpublish`.
- A deterministic mock LLM that checkpoints each section. The real Claude API only runs with `--llm claude`.
- A worker entry point with SIGTERM handling, and a curl walkthrough.

**Engine-side changes**
- `deploy/engine.Dockerfile` plus an opt-in `engine` profile in Compose, so the SDK tests and the demo have an engine to talk to.
- One bug fix in `conductor-core`, found by a Python test: a retried signal after the workflow closed returned 409 instead of 200.
- One testkit change: an explicit failure type for workflow failures (design choice 6).

**CI**: a second job runs Python unit tests, builds the engine, starts it with Compose and runs the integration tests with `CONDUCTOR_REQUIRE_ENGINE=1`.

**Tests**:
- Python: 50, all green. 30 unit tests (replay driver, Saga, stubs) need no engine. 20 integration tests: 8 worker, 7 conformance, 5 demo.
- Java: 258, all green (core 114, proto 1, testkit 27, server unit 40, server integration 76). That is 9 more than M4, 7 of them `ConformanceIT`. A full `verify` takes about 1m40s, and three consecutive runs passed after the port fix below.

## Design choices, and why

### 1. Workflow coroutines are driven by hand, not by asyncio
`async def run()` is the natural way to write "start three activities, wait for all of them" in Python. But an asyncio event loop decides when callbacks run based on I/O readiness and timing, and that isn't reproducible on replay. The SDK therefore never gives the coroutine to asyncio. It calls `coroutine.send(None)` itself, and the coroutine only ever awaits SDK `WorkflowFuture`s, which complete when the driver delivers the matching history event. Execution order is a pure function of the code and the history. Awaiting a real asyncio object inside a workflow raises `WorkflowUsageError`. It fails the workflow *task*, not the workflow, because it's a code bug that a fixed deploy can recover from.
*Alternatives:* a deterministic custom asyncio event loop (Temporal's Python SDK does this). It allows more of asyncio, but it's far more code and harder to explain. Threads plus blocking calls (like the Java testkit) can't express "this OR that" waits naturally.

### 2. Replay in rounds, one per past workflow task
The driver doesn't feed the whole history to the coroutine at once. It replays task by task. For each completed workflow task, it delivers only the events that existed when that task ran, runs the code until it blocks, and requires the produced commands to match the commands recorded after that task's `WorkflowTaskCompleted`. Why it matters: if all results were visible at once, `gather` or a signal-versus-timer race could resolve in an order the live run never saw, so replay would follow a different path than history. It wouldn't even crash; it would just be wrong. Rounds also give a precise error, "task 3 produced X but history has Y" (`NonDeterminismError`). I tried to mutation-test rounds by merging them, and replay failed immediately with "never scheduled" errors, so the structure is load-bearing.
One deliberate exception: a `CancelTimer` for a timer that fired before the task completed records nothing in history (M4 design choice 6), so the comparison drops it.

### 3. Backpressure: take a slot, then poll
An activity poller first acquires a concurrency slot, and only then long-polls. A busy worker therefore stops asking for work instead of accepting tasks it can't start. A task accepted but not started would sit in a local queue while its lease ran down, and another, idle worker couldn't take it. The engine is the queue; the worker shouldn't build a second one.

### 4. What a worker does when a report fails
- `UNAVAILABLE` (the engine is restarting): retry for up to 30 seconds with backoff, because the work is done and its result is valuable.
- `FAILED_PRECONDITION` or `NOT_FOUND` (the lease was lost, M2 fencing): drop the result, because another attempt owns the task and the engine would reject this one anyway.

Heartbeats follow the same rule: a fenced heartbeat raises `LeaseLostError` inside the activity so it can stop early. Heartbeats are throttled to one per quarter of the heartbeat timeout, so a tight loop calling `heartbeat()` doesn't flood the engine.

### 5. The conformance suite is data, not code
Two SDKs only stay compatible if something checks them against the *same* expectation. `conformance/scenarios.json` holds each scenario's expected history as compact strings (`schedule:fetch`, `complete:fetch#3`, `timer:PT1H`, `signal:approve`, `canceled`, …). Both test suites build those strings from the public REST history. They drive the engine only through REST and their own worker, so neither can cheat with internal APIs. The scenarios pin the details a second SDK gets subtly wrong: the order of commands inside one task (cancel the timer, *then* schedule the next activity), when a seq is claimed, how buffered signals look. I checked that it bites by swapping two events in one expected trace: exactly that scenario failed in both languages.

### 6. Failure types must be explicit to be portable
Writing the saga scenario exposed that a failed workflow's type was the exception class name: `ActivityFailedException` in Java, `ActivityError` in Python. A client branching on failure type would then depend on which language the worker used. Both SDKs now use the `type` of a `NonRetryableError` / `NonRetryableException` raised from workflow code, and keep the class name for anything else. Language-specific names stay possible; portable ones are an explicit choice.

### 7. The demo: checkpoint what can be resumed, restart what can't
The mock LLM writes one section at a time and heartbeats `{"sections": [...]}` after each, so a retry after a crash continues from the last checkpoint. The real Claude call is one streaming request, and half a response can't be resumed, so it checkpoints nothing and a retry starts over. A background thread heartbeats while the request is open, so a dead worker is still detected within the 2s heartbeat timeout rather than the 10-minute start-to-close timeout.
Errors are classified rather than blanket-retried:
- Bad requests and auth errors become `NonRetryableError`, because retrying can't fix them.
- Rate limits, 5xx and network errors stay retryable: the Anthropic SDK retries twice, then the engine's policy takes over.
- A safety refusal first goes to the server-side fallback model; if the whole chain declines, it becomes `LLMRefused`.

The real API is opt-in twice, with a flag *and* credentials, because every run costs money.

### 8. Integration tests need a real engine, and must not silently skip
The Python integration tests talk to a containerized engine (`docker compose --profile engine`). Locally they skip when it's down, so `pytest` alone still runs the unit tests. In CI, `CONDUCTOR_REQUIRE_ENGINE=1` turns a skip into a failure: a suite that quietly skips everything proves nothing and looks green. The demo's kill tests run the worker as a separate OS process and hard-kill it. Killing a thread in-process would skip the part that matters: the worker gets no chance to report anything.

## Bugs and surprises caught along the way
- **A real engine bug, found by the second SDK.** A client retried a signal (same `Idempotency-Key`) just after the workflow had completed and got `409 Workflow closed`. The first attempt *had* been recorded, so the honest answer is "duplicate, 200". The decider checked "closed" before "already seen". Swapping the checks fixed it, and a core unit test pins it. The Java tests never retried after completion, so a second client written from the outside found what the first missed.
- **A stale jar, twice.**
  - `mvnw package` printed "Replacing main artifact" but the boot jar still held the *old* core jar. Maven's jar plugin skips a module whose own classes didn't change, so only `conductor-core`'s jar was rebuilt, and the repackaged server jar reused the stale archive. The engine image kept running pre-fix code. The fix is `clean package` for anything that ships, which is now in the compose comment, the README and CI.
  - Later, a `-pl conductor-server` run without `-am` resolved the testkit from `~/.m2` and failed the saga scenario with the old failure type. Not flaky, just stale. I verified both by comparing checksums and rerunning, not by retrying until green.
- **A latent port race in the M3 crash-test harness.** One `verify` failed because `EngineCrashRecoveryIT`'s engine child process couldn't bind its HTTP port. The harness picked ports with `new ServerSocket(0)` and closed them before the child bound them. Those are *ephemeral* ports. Windows hands them out sequentially and also uses them for every outgoing connection (Postgres, Docker, HTTP clients), so one of those took the port in between. Ports are now picked at random from 20000–29999, below the ephemeral range, where outgoing sockets never land. It had never failed before, so the evidence is three clean runs, not a reproduction.
- **The IDE raced Maven.** After `mvnw clean verify`, 10 testkit tests failed with `ClassNotFoundException: TimerAndSignalReplayTest$1`. VS Code's Java extension compiles into the same `target/` folders with Eclipse's compiler, which builds enum switches without javac's `$1` helper class. It rebuilt after the `clean` and deleted that class mid-run. Not a code problem, and CI is unaffected (a fresh checkout and no IDE), but worth knowing: don't `clean` while the IDE is building.
- **Windows paths in codegen.** `grpc_tools.protoc` mis-handled backslash paths; `scripts/gen_proto.py` passes POSIX-style paths.

## Mutation checks (remove the mechanism, the test must fail)
| Mechanism removed | Test | Result |
|---|---|---|
| Per-round command comparison (`_require_same_commands`) | 3 `NonDeterminismError` unit tests | all fail |
| Marking a timed-out signal wait as finished | `test_signal_after_a_timeout_is_kept_for_the_next_wait_...` | the expired wait swallows the late signal, the next wait never gets it → fails |
| Expected trace order (swap `canceled` and `schedule:publish`) | conformance, both languages | that one scenario fails in Java and in Python |
| Explicit workflow failure type (stale pre-fix testkit) | Java conformance, saga scenario | `failed:NonRetryableException` ≠ `failed:OrderFailed` |
| Mock LLM resuming from its heartbeat checkpoint | demo kill test | attempt 2 starts at section 1 → fails |

All were restored, then the full suites passed.

## Alternatives considered (summary)
| Decision | Chosen | Alternative | Why not |
|---|---|---|---|
| Running workflow coroutines | Manual `send()` on SDK futures | asyncio, or a custom deterministic loop | Non-deterministic, or much more code |
| Replay granularity | One round per past workflow task | Deliver the whole history at once | Can follow a path the live run never took |
| Worker concurrency | Threads + semaphore, slot before poll | Prefetch into a local queue | Leases expire on queued tasks |
| Client HTTP | stdlib `urllib` | `requests`/`httpx` | One less dependency for 5 endpoints |
| SDK compatibility | Shared expected traces in JSON | Each SDK tests itself | Two self-consistent but incompatible SDKs |
| Workflow failure type | Explicit type when given | Always the class name | Differs per language |
| Demo LLM | Mock by default, Claude opt-in | Real model by default | Costs money, nondeterministic tests |

## Known gaps (deliberately deferred)
- **No workflow versioning API** (Temporal's `patched()`). Changing code with workflows in flight is detected (`NonDeterminismError`) but not supported.
- **No sticky execution / workflow cache.** Every workflow task replays from the first event. Fine for agent workflows with tens of steps; long histories would want caching (SPEC §10).
- **Payloads are JSON only.** No custom converters, no encryption.
- **The worker isn't asyncio-native.** Async activities each run on their own short event loop in a thread, which is simple but costs a loop per call.

## Interview questions

**1. Why can't you just run workflow code on asyncio?**
Replay must make the same decisions every time from the same history. asyncio decides what runs next based on I/O readiness and timer expiry, which differ between the live run and a replay hours later on another machine. Take `gather(a, b)` where both results are in history: asyncio might resume in either order, and if the code branches on whichever finished first, replay diverges. So the SDK drives the coroutine itself with `send()`, and the coroutine only awaits SDK futures that complete when the driver delivers the matching history event. Order then depends only on history. Awaiting real asyncio objects inside a workflow is rejected with a clear error. Real I/O belongs in activities, which can use asyncio freely.

**2. What does "replay in rounds" mean and what bug does it prevent?**
History is split at each completed workflow task. For round N, the driver delivers only the events the live worker had seen when it ran task N, runs the code until it blocks, and checks that it produced the same commands history recorded for that task. If you delivered everything at once, the code could see a result that didn't exist yet when the original decision was made. For example, a signal and a timer: with all events visible, a `wait_for_signal(timeout)` could resolve differently from the live run. Replay wouldn't crash; it would quietly diverge, which is worse. Rounds also give a precise error: which task, expected which command, got which.

**3. Your worker loses its lease while an activity is still running. What happens to the result?**
The engine's lease reaper gave the task to another attempt with a new fencing token. When the old worker finishes, its `CompleteActivityTask` carries the old token, the engine answers `FAILED_PRECONDITION`, and the worker drops the result. That's correct: the engine has already moved on and must accept exactly one outcome. If the activity heartbeats, it finds out sooner: the heartbeat call fails, the SDK raises `LeaseLostError` inside the activity, and it can stop wasting work. Side effects may still have happened twice, which is why activities get an idempotency key and should use it with external systems.

**4. How do you know the Python SDK and the Java testkit behave the same?**
A shared conformance file. Each scenario lists the history it must produce, as compact strings: which activities were scheduled, which attempt completed, timers started, fired or cancelled, signals, and the final outcome. Both SDKs implement the same workflows idiomatically, drive the engine only through its public APIs, and assert the exact trace. That pins the order of commands within one task, when a sequence number is claimed and how buffered signals look, which are the details a second SDK gets subtly wrong. I checked it bites by changing one expected trace: exactly that scenario failed in both languages. It also found a real mismatch: the two SDKs reported different failure types for the same failed workflow.

**5. Walk me through killing the demo worker mid-LLM-call.**
The `draft_report` activity heartbeats every section with `{"sections": [...]}`. That extends the lease, and the engine stores the latest details. Hard-kill the process and the heartbeats stop. After the 2s heartbeat timeout, the lease reaper times out the attempt and, per the retry policy, schedules attempt 2. A new worker polls it and gets the last heartbeat details. The mock skips the sections already written. At most the one section being checkpointed at the moment of the kill is redone. The workflow itself never noticed: it's still waiting on the same activity future, and the next workflow task replays history and moves on to waiting for review. With the real Claude call there's no partial checkpoint, so attempt 2 re-sends the request. That's a cost trade-off I document rather than hide. The second kill test shows the other half: kill the worker while it waits for approval, approve while no worker exists, restart, and the LLM is never called again, because its result is in history.

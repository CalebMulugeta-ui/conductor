# Milestone 3: Crash recovery, replay checks, fault injection

## What was built

M2 made workers run workflows. M3 proves the engine's main promise by **killing things**: workers at every dangerous point of the protocol, and the engine process itself. Every workflow must still complete exactly once, with a valid history.

**`conductor-core`**
- `HistoryInvariants`: a history checker used as the test oracle. It re-derives the rules every history must satisfy, independently of the engine's reducer, then also replays with the reducer.

**`conductor-testkit`**
- `WorkflowReplayer`: replay pulled out of `TestWorker` into a pure function (history in, commands or failure out), so it's unit-tested without a server.
- **Determinism checks:** a different activity at a recorded seq, or code that no longer reaches a recorded activity, raises `NonDeterminismError`, which the worker reports with `FailWorkflowTask`.
- **Fault injection:** a `FaultInjector` can kill a worker at three named points (see design choice 3).
- **Report retry:** `Complete`/`Fail` calls are retried while the engine is `UNAVAILABLE`. The engine-crash test found that this was missing (see "Bugs and surprises").

**`conductor-server` tests**
- `NonDeterminismIT`: deploying changed code blocks the workflow, and redeploying fixed code resumes it.
- `WorkerCrashRecoveryIT`: one test per worker fault point.
- `EngineProcess`: runs the engine in a child JVM that a test can hard-kill.
- `EngineCrashRecoveryIT`: kills the engine while every workflow holds an activity lease, and measures recovery.
- `ChaosIT`: 200 workflows, random worker crashes and three engine kills.

**Tests: 170, all green** (core 75, proto 1, testkit 10, server unit 29, server integration 55). A full `verify` takes about 1m45s, and three consecutive runs all passed. Highlights from the chaos test (one run, before the ghost-poll fix):

| | |
|---|---|
| Workflows | 200, all completed exactly once, every history valid |
| Worker crashes | 81 (28 holding a workflow task, 22 before an activity ran, 31 after the activity's side effect) |
| Engine kills | 3 (SIGKILL / TerminateProcess), one of them while workflows were still being started |
| Activity executions | 677 for 600 activities (at-least-once), deduplicated to 600 ledger entries by idempotency key |
| Runtime | about 60s before the ghost-poll fix, **about 20s after** (many slow recoveries had been tasks leased to dead polls) |

## The worst case, end to end: crash after the side effect
```
worker A: PollActivityTask ─────► lease: token T1, attempt 1
worker A: charge the card ───────► payment provider stores key "wf-7/2"         (side effect happened)
worker A: (killed before CompleteActivityTask)
engine:   sees nothing. From here this is indistinguishable from "A died before charging".
reaper:   lease expired ─────────► retry: same row, attempt 2, visible after backoff
worker B: PollActivityTask ─────► lease: token T2, attempt 2, SAME idempotency key "wf-7/2"
worker B: charge the card ───────► provider sees key "wf-7/2" again → returns the first result, no new charge
worker B: CompleteActivityTask(T2) ─► ActivityTaskCompleted{attempt: 2}
```
The activity *ran* twice, and nothing can prevent that (see interview question 3). The idempotency key is what turns "ran twice" into "charged once". `WorkerCrashRecoveryIT.crashAfterTheSideEffectRunsTheActivityAgainAndTheIdempotencyKeyAbsorbsIt` asserts exactly this: 2 runs, 1 ledger entry, written by attempt 1.

## Design choices, and why

### 1. The test oracle doesn't trust the code under test
The chaos test needs an oracle that answers "is this history valid?" for hundreds of histories. The obvious answer is `WorkflowState.replay(history)`, but the engine already validated every event with that same reducer before writing it. If the reducer had a bug that allowed an illegal transition, the engine would write the illegal event *and* the oracle would accept it. So `HistoryInvariants` re-derives the rules with its own simple bookkeeping:
- seqs are contiguous from 1;
- there is exactly one start event, and at most one terminal event, which must be last;
- command events only follow `WorkflowTaskCompleted`;
- at most one workflow task is open at a time, and every started/closed event matches the open one;
- each activitySeq is scheduled once, and each scheduled activity gets at most one outcome.

It *then* also runs the reducer, because a history the reducer rejects could never be loaded again. Two implementations that must agree is the same idea as N-version programming, on a small scale.

*Package detail:* the checker lives in `core.check`, not `core.history`, because it uses `core.state` and `core.state` already depends on `core.history`. Putting it in `history` would have created a package cycle.

### 2. Determinism checks: compare the step, not the data; block, don't fail
The engine never runs workflow code, so only the SDK can notice that replay diverged. Two checks:
1. **Same activity type at the same seq.** History says seq 1 was `charge`; the code now calls `refund`. That's a reorder or a replaced step.
2. **Every recorded activity is still reached.** The code finished after 1 activity, but history has seq 2 scheduled. The code took a different branch.

Choices inside that:
- **Only the type is compared, not the input.** Temporal makes the same choice. Inputs are usually built from earlier recorded results, so they match anyway. Comparing them would also turn a harmless fix (say, a corrected prompt template) into a stuck workflow.
- **`NonDeterminismError` extends `Error`.** Workflow code often has `catch (Exception e)`. If that could swallow the error, the workflow would carry on with a corrupted view of its own past. A test checks this (`workflowCodeCannotSwallowANonDeterminismError`).
- **The workflow is blocked, not failed.** The worker sends `FailWorkflowTask`, not `FailWorkflow`. The engine retries the workflow task with backoff (1s doubling to 60s) for as long as needed. Non-determinism is a *deployment bug*, not a business failure, so the fix is to deploy correct code, after which the workflow resumes by itself. `NonDeterminismIT` demonstrates the full cycle, and checks that the activity already recorded is replayed, not run again.

### 3. Fault injection at protocol points, not at random
Killing a worker at a random instant mostly hits the idle long poll, which tests nothing. What matters is *what the worker holds* when it dies, so the injector fires at three named points:

| Point | Worker holds | Engine must |
|---|---|---|
| `WORKFLOW_TASK_RECEIVED` | a workflow-task lease | time it out, reschedule it, and let another worker replay it |
| `ACTIVITY_RECEIVED` | an activity lease; no side effect yet | retry it (attempt 2) |
| `ACTIVITY_EXECUTED` | an activity lease; the side effect **already happened** | retry it, so the activity runs twice; the idempotency key absorbs the duplicate |

A "crash" drops the gRPC channel and stops every poller without sending anything, which is what the engine sees when a process dies. It throws a private `SimulatedCrash` (an `Error`) to unwind the thread it happened on. The targeted tests (`WorkerCrashRecoveryIT`) use a deterministic injector ("crash the first time X happens"), and the chaos test uses a random one.

### 4. The engine is killed as a process, not stopped as a Spring context
The SPEC first said "stop and recreate the Spring context". That's a **graceful** shutdown: in-flight calls finish, the gRPC server drains and transactions commit. Nothing is lost, which is exactly the case that doesn't need testing. Production failures are OOM kills, node loss and `kill -9`.

So `EngineProcess` launches `ConductorServerApplication` in a child JVM and calls `destroyForcibly()` (SIGKILL on Linux, TerminateProcess on Windows). This exercises things a context close never would:
- Transactions in flight are rolled back by Postgres when the connection drops.
- A response the engine committed but never sent is lost, so the worker can't tell whether its call took effect.
- Every long poll fails with `UNAVAILABLE` at once.

Implementation details:
- The child inherits the test classpath through the `CLASSPATH` environment variable rather than `-cp`, because Windows limits command lines to 32K characters.
- Ports are fixed across restarts, so workers reconnect to the same address, as they would behind a load balancer.
- Startup is about 3.3s.

### 5. Leases live in the database, so they outlive the node that granted them
`EngineCrashRecoveryIT` parks 10 workflows inside a gated activity, kills the engine and opens the gate during the outage. After restart, all 10 completions are accepted with the **original lease tokens**: no attempt 2, and each activity ran once. This works only because a lease is a row in Postgres, not memory in the engine. Stateless engine nodes are what make "restart" and "scale out" (M6) cheap.

### 6. Retry reports on `UNAVAILABLE`, which is safe because of fencing
`UNAVAILABLE` is ambiguous: the engine may have committed the completion and died before replying, or it may have died first. The worker retries either way:
- **The first try had not committed:** the retry applies it.
- **The first try had committed:** the task is now `COMPLETED`, so the retry fails the fenced `status = 'LEASED' AND lease_token = ?` check and gets `FAILED_PRECONDITION`, which the worker treats as "already handled" and drops.

That makes the report idempotent without any extra request ID. This is the same fencing from M2, now earning its keep a second way. Workers also call `channel.resetConnectBackoff()` on `UNAVAILABLE`. gRPC's reconnect backoff grows toward 2 minutes, and without the reset a worker could sit idle long after the engine is back.

### 7. Long polls check that the caller is still there
This was a real engine bug, found by M3's tests. A long poll waits *on the server*. When a worker dies, gRPC cancels the call, but the server-side loop kept waiting, and the next commit woke it up like any other poll. The ghost poll then leased the task to a caller that no longer existed: the response went nowhere, and the task sat until its lease expired. The poll loop now checks `Context.current().isCancelled()` (passed in as a `BooleanSupplier`, so `WorkerTaskService` stays free of gRPC) before every lease attempt.

A small window remains: a cancel that arrives *after* the lease commits but before the response is sent. No check can close that, because the commit and the send are two separate steps; the lease timeout covers it. The goal was to make the window small, not to pretend it is zero.

### 8. Chaos test design: make the faults provable and the run diagnosable
- **Restarts are triggered by progress, not by time.** Restart 1 happens when half the workflows have been *started*, so client start requests are hitting a dead engine; this also exercises idempotent start, because retried POSTs must not create duplicates. Restarts 2 and 3 happen at one third and two thirds *completed*. Time-based triggers would be flaky on a slow CI machine.
- **The test asserts that faults happened.** At least one crash at every fault point, at least one `WorkflowTaskTimedOut` in some history, and more activity executions than activities. A chaos test that passes because nothing went wrong proves nothing.
- **The checks:** every workflow is `COMPLETED`, has exactly one `WorkflowExecutionCompleted`, has contiguous seqs, passes `HistoryInvariants` and has the right result. The ledger has exactly 3 × 200 keys. No task rows are left unfinished.
- **The seed is logged** and can be replayed with `-Dchaos.seed`. Thread timing still varies, so a rerun is similar, not identical. Size is set with `-Dchaos.workflows`.
- **3% crash probability per fault point** gives about 70 to 80 crashes per run. That's enough to cover every point many times, while workflows still make progress.

### 9. Recovery time: measure the two parts separately
`RecoveryLog` records two durations to `target/recovery-times.csv`:
- **Startup:** process launch until readiness is UP. About 3.2 to 3.3s; JVM plus Spring Boot boot time dominates.
- **Resume lag:** ready until the first new history event. About 45 to 470ms; workers reconnecting and polling, plus reports landing.

Splitting them shows where the time goes. Startup is what you'd optimize (CDS/AOT, or keeping more nodes running, which is the M6 answer). Resume lag shows that the *engine's* recovery logic adds almost nothing. These are test-machine numbers, not benchmarks; M9 measures recovery under load and records it in `docs/benchmarks.md`.

## Bugs and surprises caught along the way
- **Ghost long polls (an engine bug).** `WorkerCrashRecoveryIT` passed alone but failed in the full run: an activity succeeded on attempt **3**, not 2. The crashed worker's *second* poller was still waiting on the server and got leased attempt 2. `AbandonedPollIT` reproduces it deterministically: start a poll, kill its channel, schedule work, and check that a live worker gets attempt 1. It failed before the fix (design choice 7). Lesson: "passes alone, fails in the suite" was a real race, and treating the flaky test as a bug found it.
- **A worker silently dropped results during an engine restart.** The first engine-crash design would have passed eventually, because the leases would expire and the activities would re-run. The gated test made the bug visible: an activity that finished during the outage lost its report and ran again. Fixed with report retry (design choice 6). The mutation check confirmed it: with retry disabled, no workflow progresses within 30s of restart.
- **Each workflow start took about 100ms in the chaos test.** Awaitility waits one poll interval before its *first* check by default, so 100 starts took 21s. Fixed with `pollDelay(Duration.ZERO)`.
- **`"[" + input + "]"` is a JSON array, not a string.** The test expected `"[[[0]]]"` with quotes. The engine was right and the test was wrong.
- **`jsonb` normalizes whitespace** (`{"a":1}` comes back as `{"a": 1}`), so results are compared with `isEqualToIgnoringWhitespace`.
- **A package cycle avoided:** `HistoryInvariants` needed its own package (design choice 1).

## Mutation checks (remove the mechanism, the test must fail)
| Mechanism removed | Test | Result |
|---|---|---|
| Activity-type determinism check | `WorkflowReplayerTest` | 2 tests fail |
| Report retry on `UNAVAILABLE` | `EngineCrashRecoveryIT` | fails: no progress within 30s after restart |
| Caller-gone check in the long poll | `AbandonedPollIT` | fails: the live worker gets no task (written red-first, before the fix) |
| Lease reaper's expired-lease scan | `ChaosIT` (40 workflows) | fails: stuck work is never recovered; under 1/3 of workflows complete within 2 minutes |

Each mutated file was restored before committing.

## Alternatives considered (summary)
| Decision | Chosen | Alternative | Why not |
|---|---|---|---|
| Test oracle | independent `HistoryInvariants` plus the reducer | reducer only | shares the reducer's bugs |
| Determinism check | activity type plus "all recorded steps reached" | also compare inputs | blocks harmless fixes; inputs derive from recorded results anyway |
| On non-determinism | fail the workflow *task* (blocked, retried) | fail the *workflow* | a deployment bug shouldn't permanently fail business processes |
| Engine crash | child JVM with `destroyForcibly` | close the Spring context | graceful; loses nothing; tests the easy case |
| Engine crash | child JVM with test classpath | the packaged jar | the jar only exists after `package`, which breaks running one IT from the IDE |
| Worker crash | named protocol points | kill at random times | random kills mostly hit idle polls |
| Chaos triggers | progress thresholds | timers | flaky on slow machines |
| Duplicate side effects | idempotency key, deduplicated downstream | exactly-once activities | impossible without the downstream system's participation |

## Known gaps (deliberately deferred)
- **One engine node at a time.** The chaos test kills and restarts a single node, so workflows pause for about 3.5s. Several nodes sharing one database is M6, which tests the scanners under `SKIP LOCKED` across nodes.
- **The database is never killed.** Postgres is the single point of truth and failure (SPEC §10). Surviving its loss needs failover (RDS Multi-AZ), and the engine just retries connections.
- **Engine kills land at random instants.** There is no hook to kill exactly between "transaction committed" and "response sent". Many restarts under load hit it probabilistically, and the report-retry/fencing argument covers it.
- **A "crashed" worker's other threads may keep running user code briefly.** A real process would stop instantly. That's harmless here: their reports can't reach the engine because the channel is shut down, but an activity's in-process side effect (a counter) can still happen. That's actually the at-least-once case, so the assertions are written to tolerate it.
- **No network partitions** (a live worker cut off from the engine). From the engine's side that is the zombie worker case, which M2 covers with fencing tokens.

## Interview questions

**1. Your engine says workflows complete "exactly once" but activities run "at least once". Why the difference, and how do you test both?**
Workflow state changes are writes to *my* database inside a transaction that locks the workflow row, so they are atomic: either the event and its task changes commit together, or nothing does. Fencing tokens stop stale writers. Activities have side effects in *other* systems: the engine can't atomically "call Stripe and record that I called Stripe". If a worker dies after the side effect and before reporting, the engine can't tell that apart from dying before it, so it must retry. The chaos test asserts exactly one `WorkflowExecutionCompleted` per workflow, *and* that activity executions exceed activity count (at-least-once really happened), *and* that the idempotency-keyed ledger has exactly one entry per activity (the duplicates were absorbed).

**2. How do you know your chaos test would catch a real bug?**
Three ways:
- It checks the outcome with an oracle that doesn't share code with the engine's validator.
- It asserts that the faults actually happened: crashes at every injection point, timed-out tasks visible in histories, duplicate activity executions.
- I mutation-tested it: with the lease reaper's expired-lease scan disabled, work held by crashed workers is never recovered and the test fails. The same check on the report retry and the determinism checks showed their tests fail without them.

**3. A worker charges a card and crashes before reporting. Why can't Conductor guarantee the card is charged only once, and what does it do instead?**
Two separate systems (the payment provider and Conductor's database) would have to commit atomically, and with failures possible at any point, no message protocol achieves that (the Two Generals problem). The engine only knows a lease expired; it can't know whether the charge happened. So it guarantees at-least-once execution and hands every attempt the same stable idempotency key, `"{workflowId}/{activitySeq}"`. The provider stores the key with the result and returns the stored result on a repeat. That makes the *effect* happen once even though the *call* happens twice. Our test shows exactly this: 2 runs, 1 ledger entry, written by attempt 1.

**4. What happens if you deploy a change to workflow code while workflows are running?**
On the next workflow task, the worker replays the history with the new code. If the new code asks for a different activity at an already-recorded position, or stops before reaching activities already recorded, the SDK throws `NonDeterminismError` and reports `FailWorkflowTask`. The engine records `WorkflowTaskFailed{NonDeterminismError}` and keeps retrying with backoff; the workflow stays `RUNNING` and is not corrupted. Rolling back, or deploying code that matches the history, lets the next retry succeed. Production systems also support versioning with `patched()`/`getVersion()` markers so old and new executions can coexist; that's a known limitation here (SPEC §10).

**5. Why did you kill the engine as a separate process instead of shutting down the Spring context in the test?**
Closing a context is a graceful shutdown. In-flight requests finish, the gRPC server drains and transactions commit, so nothing interesting can go wrong. Real crashes don't drain. With `destroyForcibly()`:
- Postgres rolls back the dead node's open transactions.
- A response the engine had committed but not sent is lost, so the worker sees `UNAVAILABLE` without knowing whether its call took effect.

That ambiguity exposed a real bug: the worker dropped results it couldn't report. The fix (retry reports, which is safe because a duplicate is rejected by the fencing check) only exists because the test was harsh enough to need it.

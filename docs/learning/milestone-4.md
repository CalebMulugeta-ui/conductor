# Milestone 4: Durable timers, signals, sagas

## What was built

M3 proved that workflows survive crashes. M4 adds the three things real agent workflows need beyond "run these steps": **waiting** (durable timers), **talking to humans** (signals, e.g. an approval), and **undoing** (sagas). Timers and signals need engine support. Sagas need none, which is itself a design point.

**`conductor-core`**
- New events: `TimerStarted{timerSeq, duration}`, `TimerFired`, `TimerCanceled`, `SignalReceived{signalName, payload, requestId}`. New commands: `StartTimer`, `CancelTimer`.
- Reducer rules: a timer seq starts once and closes once (fired *or* cancelled), signals only while running, and a signal request id at most once per history.
- Deciders: `fireTimer` (idempotent), `signal` (rejects closed workflows, deduplicates by request id), and `CancelTimer` handling for the race in design choice 6.
- `HistoryInvariants` checks the new rules with its own bookkeeping. The sealed `HistoryEvent` interface made this mandatory: the checker's exhaustive `switch` stopped compiling until it handled the new events.

**`conductor-server`**
- Proto: `StartTimerCommand`, `CancelTimerCommand`. Flyway `V3__timers.sql`: the `timers` table plus a partial index on pending fire times.
- `TimerFirer`: a background scanner on every node that fires due timers. `LeaseReaper` and `TimerFirer` now share a `BackgroundScanner` base class.
- `POST /api/v1/workflows/{id}/signals/{name}`: 202 recorded, 200 duplicate (`Idempotency-Key`), 409 closed, 404 unknown.

**`conductor-testkit`**
- `ctx.sleep(duration)`, `ctx.waitForSignal(name)` and `ctx.waitForSignal(name, timeout)`. All durable steps now share **one seq counter**.
- `Saga`: register compensations, run them newest-first.
- `ReplayVerifier`: re-runs workflow code on each past workflow task's history prefix and requires the recorded commands (design choice 9).

**Tests: 249, all green** (core 113, proto 1, testkit 26, server unit 40, server integration 69). That is 79 more than M3. A full `verify` takes about 1m40s, and three consecutive runs all passed. The chaos test now gives every workflow a durable timer. In the three `verify` runs there were 70, 71 and 70 worker crashes and 3 engine kills each, and all 200 timers per run fired exactly once.

## The race, end to end: approve vs. time out
The approval workflow: `draft` (seq 1) → `waitForSignal("approve", 1h)` (seq 2) → `publish` or `escalate` (seq 3).
```
seq 9   WorkflowTaskCompleted         worker reached the wait, no signal in its history
seq 10  TimerStarted{timerSeq 2, PT1H}
seq 11  SignalReceived{"approve"}     human clicks approve (REST → engine, one transaction)
seq 12  WorkflowTaskScheduled         the signal woke the workflow
seq 13  WorkflowTaskStarted
        worker replays from seq 1: draft → recorded result; wait → signal at 11, no TimerFired → SIGNAL WINS
seq 14  WorkflowTaskCompleted
seq 15  TimerCanceled{2}              the timeout is moot; don't let it wake the workflow later
seq 16  ActivityTaskScheduled{3, publish}
```
Now replay this history a thousand times, on any worker, after any crash. The wait sees the signal at seq 11 and no `TimerFired` before it, so it always picks the signal. If the timer had fired first (`TimerFired` at seq 11, signal at 12), every replay would pick the timeout. The outcome is a function of the history, not of when the code happened to run. `WaitForSignalIT` runs both branches end to end, and `ReplayVerifier` re-derives every decision in both histories.

## Design choices, and why

### 1. A timer is engine state. "Sleeping" is SDK code that blocks on it
`ctx.sleep(1 day)` doesn't sleep. It emits `StartTimer` and the workflow task ends. The engine records `TimerStarted` and inserts a `timers` row **in the same transaction**. Nothing waits in memory anywhere. When the firer appends `TimerFired`, a workflow task runs, the code replays to the `sleep` call, sees the timer fired in history, and continues. So a 30-day sleep costs one row, and it survives any number of restarts. `TimerSurvivesEngineRestartIT` kills the engine after the timer starts. The 1s timer comes due while the engine is down (a restart takes about 3s), and it fires exactly once on the first scan after restart, never early.

`TimerStarted` records the **duration, not the fire time**. The fire time is the event's database timestamp plus the duration. Deciders stay pure (no clock argument), and the fire time can still be derived from history alone.

*Alternative:* an in-memory timer wheel or `ScheduledExecutorService`. It's precise, but every pending timer is lost on a crash, and it doesn't work with several nodes. You'd need the table anyway, so the table is the timer.

### 2. Exactly-once firing comes from the transition, not from the scan
Every node scans `timers WHERE status = 'PENDING' AND fire_at <= now()` **without locks**, so two nodes can pick the same timer. Each fires it in its own transition under the workflow lock. The second finds the timer no longer open, and `fireTimer` returns no events. Behind that, the reducer would reject a second `TimerFired` anyway.

The test: eight concurrent `fire()` calls plus the background firer on one due timer must produce exactly one `TimerFired`. The first version of this test called `runOnce()`, and I noticed it probably wasn't racing at all: the 50 ms background firer usually won, so the 8 scans found nothing. Calling `fire(due)` directly makes every extra call exercise the guard.

*Why not `SELECT … FOR UPDATE SKIP LOCKED` on the timer rows?* It would only reduce wasted work, not add safety, and it would take the timer-row lock before the workflow-row lock. That inverts the lock order every other transition follows (SPEC §4.2) and invites deadlocks. It's the same reasoning as M2's lease reaper.

### 3. The `timers` row is an index. History is the truth
The row exists so the firer doesn't replay histories to find due timers. Every status change (`FIRED`, `CANCELED`, and cancelling all pending timers when the workflow closes) happens in `EventStore.materialize`, in the same transaction as the event that causes it. So the row and the history can't disagree. That's the same reason the task queue lives in Postgres (no dual write). A defensive `retireIfPending` stops a row from being rescanned forever if history ever says the timer is closed while the row says pending.

### 4. One seq counter for every durable step
Activities and timers draw from one SDK counter, so the code's *n*th durable step is seq *n* whatever its kind. The determinism check from M3 then compares step kinds for free: "history recorded a timer at seq 2 but the code now calls activity 'publish'" is detected, as is a recorded timer the code no longer reaches. The engine still keeps activity and timer seqs in separate namespaces (it doesn't need to care), and an activity's idempotency key is still `{workflowId}/{seq}`.

### 5. Wait-for-signal: history order decides, and the seq is always claimed
Two rules make the race deterministic, and each has a test that fails without it:
- **Decide by history order.** The next unconsumed matching signal wins only if it is recorded before `TimerFired`. A run that sees neither blocks without committing to anything. Blocked runs produce no decision, and history is append-only, so the first run that *does* decide sees a history every later replay contains as a prefix. They agree. This even covers a signal recorded *before* `TimerStarted` (it arrived while the task that started the timer was in flight).
- **Always claim the timeout's seq**, even when the signal is already there and no timer is needed. Otherwise, a run that started a timer (signal not yet arrived) and a later replay that finds the signal would number `publish` as seq 3 and seq 2 respectively, and the replay would be non-deterministic against its own history.

`waitForSignal(name)` without a timeout never emits a command, so it claims no seq. Whether there's a timeout is in the code, so that's deterministic too.

### 6. A cancel that loses the race is a no-op, not an error
The signal won, so the worker sends `CancelTimer(2)`. Meanwhile the timer fired. When the completion arrives, the timer is already closed. Rejecting the completion would fail a worker that did nothing wrong and retry the task forever. Instead the engine **records nothing for that command**. Replay sees `TimerFired` in history and never emits the cancel again, so dropping it is deterministic. A cancel for a timer that *never started* is still `INVALID_ARGUMENT`, because that is a real bug. `ReplayVerifier` knows this one legal difference.

### 7. Signals: buffered in history, deduplicated by a client key
A signal is just an event, so one sent before the workflow waits is not lost: the wait finds it in history. Successive waits consume signals of that name in order.

Clients retry on timeouts, and "approve" delivered twice could approve two things. With an `Idempotency-Key` header, the key is stored on `SignalReceived`. A retry with the same key, checked under the workflow lock, records nothing and returns **200 instead of 202**, which mirrors the idempotent start from M1 (201 vs 200). The mutation check: without the decider's check, the reducer backstop rejects the duplicate and the client sees a 500.

### 8. Sagas are workflow code, not an engine feature
`Saga` is one small testkit class: `addCompensation` after each successful step, then `compensate()` on failure runs the compensations newest-first. It needs nothing from the engine because workflow-as-code already has `try/catch`. Compensations are ordinary activities, so they get durable retries. A crash mid-compensation resumes at the next undo, because finished undos replay from history. The list needs no persistence either, since replay rebuilds it by re-running the same `addCompensation` calls. **A compensation that fails for good doesn't stop the rest.** Leaving a charge un-refunded because releasing a reservation failed would be worse. The failures are raised together as `CompensationFailedException`.

*Alternative:* Step Functions-style per-step compensation declared in a DSL. That's necessary when the workflow *is* a DSL, but redundant when it's code.

### 9. Check determinism against real histories, not just hand-written ones
Hand-built histories test the cases I thought of. `ReplayVerifier` checks the property itself on histories the engine actually wrote. For each completed workflow task, it replays the code on exactly what that worker saw (history up to its `WorkflowTaskStarted`) and requires the same commands that were recorded after that task's `WorkflowTaskCompleted`. If every past decision can be reproduced, any future replay will reproduce it too. It runs on every history in `WaitForSignalIT`, `SagaIT`, `TimerSurvivesEngineRestartIT`, and all 200 chaos workflows.

## Bugs and surprises caught along the way
- **The sealed hierarchy forced the oracle update.** Adding the four events broke `HistoryInvariants`' exhaustive `switch` at compile time. Without it, the independent checker would have silently ignored timer events.
- **A guard test caught a missing codec sample.** `EventCodecTest.samplesCoverEveryEventType` failed in the first full `verify`. My targeted runs had skipped server unit tests, so the new events had no JSON round-trip samples. They were added, and they round-trip.
- **The first race test probably didn't race** (design choice 2). It would have passed even with no guard. That's exactly why the mutation rule exists.
- **The machine ran out of native memory** twice during builds (`hs_err_pid*.log`: "insufficient memory"). The Java processes were fine; the system's commit limit was nearly used up by other software. I capped heap sizes for my own runs (`MAVEN_OPTS=-Xmx512m`, `-DargLine=-Xmx1g`) instead of changing the project's build.

## Mutation checks (remove the mechanism, the test must fail)
| Mechanism removed | Test | Result |
|---|---|---|
| Both timer-firing guards (decider check and reducer rejection) | `TimerIT` race | more than one `TimerFired` → fails |
| Only the decider's "is the timer still open?" check | `TimerIT` race | the reducer rejects the duplicate (`no open timer 1`); it's never written, but surfaces as an error. Defense in depth, shown |
| Signal `requestId` dedup in the decider | `WorkflowApiIT` | retry gets 500 instead of 200 → fails |
| Wait claims a seq only when it starts a timer | `TimerAndSignalReplayTest` (buffered signal) | publish numbered seq 2 → fails |
| Signal wins whenever present (ignores history order) | `TimerAndSignalReplayTest` (timer fired first) | picks publish instead of escalate → fails |
| Saga runs compensations oldest-first | `SagaIT` (both tests) | wrong order → fails |
| Saga stops at the first failed compensation | `SagaIT` (permanent failure) | release never runs → fails |

All were restored from backups or git, and three full `verify` runs passed afterwards.

## Alternatives considered (summary)
| Decision | Chosen | Alternative | Why not |
|---|---|---|---|
| Where timers live | Postgres row + events, same transaction | In-memory timer wheel | Lost on crash, single-node |
| Firing concurrency | Unlocked scan + idempotent fire under workflow lock | `SKIP LOCKED` claim | No added safety, inverts lock order |
| Fire time in history | Duration (fire time derived) | Absolute `fire_at` in the event | Needs a clock in the decider |
| Seq numbering | One counter for all steps | A counter per step kind | Can't detect activity ↔ timer swaps |
| Signal/timeout race | History order | Whatever the worker sees first | Different workers would decide differently |
| Late `CancelTimer` | Accepted, records nothing | Reject the completion | Fails a correct worker forever |
| Signal retries | `Idempotency-Key` stored on the event | No dedup | Double approvals |
| Sagas | SDK helper | Engine-level compensation DSL | Redundant with workflow-as-code |

## Known gaps (deliberately deferred)
- **Workflow cancellation** (the M4 stretch goal) is not built. `CANCELED` is reserved in `WorkflowStatus`.
- **Timer precision** is bounded by the scan interval (default 1s). M6 could use `LISTEN/NOTIFY` or compute the next due time.
- **The testkit is sequential**: it can't wait for "signal OR activity" or run steps in parallel. The Python SDK (M5) suspends coroutines and can.
- **No retention** for fired/cancelled `timers` rows or old histories (a cleanup job would be needed in production).
- **Signal payloads are unbounded.** Production would cap their size (and history size in general, see SPEC §10).
- **No "signal-with-start"** (start the workflow if it doesn't exist, then signal it atomically).

## Interview questions

**1. How does a 30-day `sleep` survive engine restarts? Why not schedule it in memory?**
`sleep` emits a `StartTimer` command. The engine records `TimerStarted` and a `timers` row in one transaction, and the workflow task ends. Nothing is in memory, so a crash loses nothing. Any node's firer finds the row once `fire_at <= now()` (database time, so node clock skew doesn't matter), appends `TimerFired` and wakes the workflow, which replays past the `sleep`. An in-memory scheduler loses every pending timer on a crash and only lives on one node. You'd need a durable table to recover from anyway, so the table is the timer. If the timer comes due while every node is down, it fires on the first scan after one comes back, which the restart test shows.

**2. Two engine nodes pick up the same due timer at the same moment. What happens?**
Both try to fire it, each in a transaction that first locks the workflow row, so they're serialized. The first appends `TimerFired` and a workflow task. The second replays history, sees the timer is no longer open, and records nothing. Even if that check were missing, the reducer would reject a second `TimerFired` and roll back, which the mutation check showed. I didn't use `SKIP LOCKED` on the timer rows because it adds no safety, only less wasted work, and it would lock the timer row before the workflow row, against the lock order every other transition uses.

**3. A signal and its timeout race. How do you guarantee every replay picks the same winner?**
The winner is whichever is recorded first in *history*, not whichever the worker happens to observe first. The signal wins only if it comes before `TimerFired`. A run that sees neither blocks without deciding. Because history is append-only, the first run that decides sees a prefix of what every later replay sees, so they agree. The subtle part: the wait always uses a seq for its timeout timer, even when the signal is already there. Otherwise the numbering of later steps would depend on whether the signal arrived before or after the wait, and a replay could disagree with the original run. I check this with `ReplayVerifier`, which re-derives every recorded decision from the history its worker saw.

**4. A client's `POST /signals/approve` times out and it retries. Does the workflow see two approvals?**
Not if it sends an `Idempotency-Key`. The key is stored on `SignalReceived`, and the signal transition checks, under the workflow lock, whether that key is already in history. If so, it records nothing and returns 200 instead of 202, so the client can tell, and retrying is always safe. It's the same idea as the idempotent start from M1. Without a key, two requests are two signals, because the engine can't tell a retry from a second click. That's why the key is the client's job.

**5. Why isn't saga compensation an engine feature? What if a compensation fails, or the worker crashes mid-compensation?**
Because workflows are code. "Run these undo steps in reverse if something fails" is a `try/catch` and a stack, and the engine already makes each step durable. Compensations are ordinary activities, so a flaky refund is retried by its retry policy (the test shows each compensation failing once and succeeding on attempt 2). If the worker crashes halfway, replay re-runs the same `addCompensation` calls, finished compensations return their recorded results, and it continues with the next one. If a compensation fails for good, the rest still run, because skipping a refund because a release failed is worse. Then the workflow fails with a `CompensationFailedException` listing what couldn't be undone, for a human to handle. An engine-level compensation DSL (the Step Functions style) makes sense when the workflow *is* a DSL.

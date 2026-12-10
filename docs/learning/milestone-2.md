# Milestone 2: gRPC worker protocol, leases, retries, timeouts

## What was built

Workers can now actually *run* workflows. A worker long-polls the engine over gRPC, gets a task under a time-limited **lease**, and reports back. If it dies, the lease expires and the work is retried or timed out.

**`conductor-core`** (60 tests, no I/O)
- `RetryPolicy`: capped exponential backoff with ±20% jitter, max attempts, non-retryable error types.
- `ActivityOptions`: start-to-close, heartbeat and schedule-to-close timeouts, plus a retry policy.
- `Command` (sealed): `ScheduleActivity`, `CompleteWorkflow`, `FailWorkflow`.
- `WorkflowDecisions`: pure functions from state to events (complete/fail/time out a workflow task, record an activity outcome). They enforce the **one-outstanding-workflow-task** rule.

**`conductor-proto`**: the `WorkerService` contract (7 RPCs).

**`conductor-server`**
- `TaskRepository`: `SKIP LOCKED` dequeue, leases with fencing tokens, heartbeats, retry-in-place.
- `WorkerTaskService`: every worker-facing transition, plus the reaper's timeout logic.
- `TaskNotifier`: wakes waiting long polls right after commit.
- `LeaseReaper`: finds expired leases and overdue activities every interval.
- `GrpcServer` / `WorkerGrpcService`: grpc-java on virtual threads, with graceful shutdown.

**`conductor-testkit`**: `TestWorker`, a minimal Java worker SDK that replays sequential workflows.

**Tests: 139, all green in about 40s.** Three consecutive full runs passed, so the time-based tests aren't flaky. Highlights:
- A 3-activity workflow runs end to end through real gRPC; the middle activity fails once and is retried.
- 20 concurrent workflows each complete exactly once.
- 8 concurrent pollers get 8 distinct tasks.
- An activity fails twice, then succeeds on attempt 3, with measured backoff spacing of about 200ms and then about 400ms.
- Every timeout type (start-to-close, heartbeat, schedule-to-close) has a dedicated test.
- A zombie worker from attempt 1 can't complete attempt 2.
- Shutting down releases 30-second long polls in under 5 seconds.

## The life of an activity, end to end
```
worker A: PollWorkflowTask ─────► engine: lease WT row (SKIP LOCKED), append WorkflowTaskStarted
worker A: CompleteWorkflowTask([ScheduleActivity seq=1]) ─► append WorkflowTaskCompleted + ActivityTaskScheduled,
                                                            insert ACTIVITY task row, signal pollers after commit
worker B: PollActivityTask ─────► lease row: token T1, lease = min(start_to_close, heartbeat), attempt 1
worker B: (crashes)
reaper:   lease expired ─────────► retry policy says retry: SAME row → PENDING, attempt 2,
                                   visible_at = now + backoff. No history event.
worker C: PollActivityTask ─────► lease row again: token T2, attempt 2
worker B: (wakes up) Complete(T1) ► fence check fails → FAILED_PRECONDITION   ← the zombie is stopped
worker C: Complete(T2) ─────────► append ActivityTaskCompleted(attempt=2) + WorkflowTaskScheduled
```

## Design choices, and why

### 1. Workers pull (long polling); the engine doesn't push
A worker calls `Poll…` and the call blocks up to 30s until there's work. **Why pull:** workers can sit behind NAT or firewalls with no inbound ports. They apply back-pressure naturally (a busy worker simply doesn't poll). And scaling workers needs no registration: start more processes. Long polling instead of short polling gives near-instant dispatch without hammering the DB. *Alternatives:* push over a persistent stream (more complex flow control, needs connection tracking), or short polling every N ms (wasteful, adds latency).

### 2. `FOR UPDATE SKIP LOCKED`: Postgres as a concurrent queue
```sql
SELECT … FROM tasks WHERE status='PENDING' AND task_queue=? AND visible_at <= now()
ORDER BY visible_at LIMIT 1 FOR UPDATE SKIP LOCKED
```
- With plain `FOR UPDATE`, 10 pollers would all queue up behind the first row's lock.
- Without a lock, they'd all read and lease the same row.
- `SKIP LOCKED` lets each poller grab a *different* unlocked row.

The test fires 8 concurrent polls at 8 tasks and asserts that 8 distinct workflows come back. This is why M6 (multiple engine nodes) needs no new dequeue logic.

### 3. Leases plus fencing tokens
A lease is a time-limited claim. Every lease gets a fresh `lease_token` (`gen_random_uuid()`), and completion succeeds only if the token still matches *and* the row is still `LEASED`.

**What I learned by deleting the check (a mutation test):** my first stale-lease test used *workflow* tasks, and it still passed with the token check removed. The reason: a timed-out workflow task is rescheduled as a *new row*, so the stale token points at a row that's already `COMPLETED`. *Activity* retries reuse the *same row*, which is `LEASED` again by attempt 2, so there the token is the only fence. I added `zombieWorkerFromAnEarlierAttemptCannotCompleteTheRetry`, confirmed it **fails** without the token check, and recorded the distinction in SPEC §6.3. Lesson: **a test passing doesn't mean it tests what its name says.** Break the mechanism and watch the test fail.

### 4. Retries reuse the task row and write no history event
A retry sets the row back to `PENDING` with `attempt+1` and `visible_at = now + backoff`. Only the final outcome (`ActivityTaskCompleted`/`Failed`/`TimedOut`) is recorded in history. **Why:** every workflow task replays the full history, so a flaky activity that retried 50 times would otherwise add 50 events to every future replay. Temporal makes the same choice. Attempt details live on the task row (`attempt`, `last_failure`).

### 5. Backoff with jitter: `min(max, initial × coeff^(n−1)) × (1 ± 20%)`
- **Exponential** growth backs off a struggling dependency (e.g. a rate-limited LLM API).
- The **cap** stops delays from growing forever.
- **Jitter** desynchronizes clients. If 1,000 activities fail together during an outage, without jitter they'd all retry at the same instant, forever in lockstep (the "thundering herd"). I apply jitter *after* the cap; otherwise every long-failing activity would retry exactly every `max` seconds, all in sync.

The random source is injected (`DoubleSupplier`), so the unit tests are deterministic. The computation stays in `double` and is capped before converting to `long`, so attempt 500 doesn't overflow.

### 6. Three timeouts, because they catch different failures
| Timeout | Catches | How it's enforced |
|---|---|---|
| start-to-close | an attempt that hangs or whose worker died | `attempt_deadline`; the lease can't be extended past it |
| heartbeat | a dead worker on a *long* activity, quickly | the lease is only `heartbeat_timeout` long, and each heartbeat extends it |
| schedule-to-close | the whole thing taking too long, retries included (or no workers at all) | every lease is capped at the deadline, plus a scan of overdue *pending* tasks |

Without heartbeats, a dead worker on a 2-hour activity is only detected after 2 hours. With a 30s heartbeat timeout, it's detected in 30s. Heartbeats also carry **progress details** to the next attempt (tested: `{"processedPages": 40}` reaches attempt 2), so a retry can resume instead of starting over.

### 7. One outstanding workflow task, enforced in the reducer
If an activity completes while a worker is *replaying* (its workflow task is started), that worker's history is stale. The engine records the event but doesn't schedule a second workflow task, because two workers replaying the same workflow could issue conflicting commands. Instead, `WorkflowState` sets `eventsUnseenByWorkflowTask`, and when the in-flight task completes, the decider adds exactly one `WorkflowTaskScheduled`. This is pure logic in core, unit-tested without a database, plus one integration test asserting "0 pending while in flight, then exactly 1".

### 8. Long-poll wake-ups: signal after commit, with a version counter
Pollers wait on a per-queue `Condition`. The signal is registered as a Spring `afterCommit` hook. **Why after commit:** if the poller woke before the inserting transaction committed, it would query, see nothing (the row isn't visible yet), and go back to sleep. The wake-up would be lost. A version counter closes the other race: the poller reads the version *before* checking the DB and only waits if it hasn't changed. I verified the test depends on this by disabling the signal, which pushed latency from under 50ms to about 1s and failed the assertion. Signals are node-local; a periodic re-check (1s) covers other nodes until M6.

### 9. Lock ordering (deadlock prevention)
Most paths lock the workflow row, then the task row. Workflow-task polling necessarily goes task, then workflow. I argued it can't deadlock (written up in the `WorkerTaskService` Javadoc and SPEC §4.2): nothing that holds a workflow lock ever waits on a *pending* workflow-task row. The reaper is the one place where it would have mattered, so it scans **without** locks and re-checks each row under the workflow lock.

### 10. History as JSON over gRPC; commands as typed protobuf
Commands are *input the engine must validate*, so they get a strict schema. History is *output*, and its schema is already defined once as Java records with a JSON encoding. Mirroring 12 event types in proto would mean two schemas to keep in sync. Payloads are validated as JSON at the gRPC boundary, because the engine embeds them raw in API responses.

### 11. Plain grpc-java on virtual threads, with graceful shutdown
`ServerBuilder.forPort(port).executor(newVirtualThreadPerTaskExecutor())`, managed as a Spring `SmartLifecycle`. **Graceful shutdown:** release every waiting long poll (they return *empty*, and the worker re-polls another node), refuse new calls, allow a grace period, then force-close. Tested by closing a real app while a 30s poll is waiting: it returns in under 5s. With the release removed, the test fails after the 10s grace period with an error.

### 12. The testkit: replay by stack unwinding
`ctx.executeActivity(...)` returns the recorded result if history has it. Otherwise it records a `ScheduleActivity` command and throws `WorkflowBlocked`, which unwinds the workflow function. `WorkflowBlocked` extends **`Error`**, so a workflow's own `catch (Exception e)` can't swallow it. This only handles sequential workflows; the Python SDK (M5) will suspend coroutines instead, which also allows parallel activities.

## Bugs and surprises caught along the way
- **`ResultSet.wasNull()` ordering.** It reports on the *last column read*. My first mapper read `activity_seq`, then `scheduled_event_seq`, then called `wasNull()`, which checked the wrong column. I caught it in review before running anything.
- **Surefire ran an integration test as a unit test.** `TestkitEndToEndIT` matches Surefire's default `**/Test*.java`. I renamed it to `WorkerEndToEndIT` and added a rule to CLAUDE.md.
- **Every cached Spring test context started a gRPC server on port 9090.** Fixed with a test-wide `conductor.grpc.port=0`.
- **Python on Windows writes CRLF by default.** That's why the edit scripts use `newline=''`.

## Alternatives considered (summary)
| Decision | Chosen | Alternative | Why not (here) |
|---|---|---|---|
| Dispatch | Long poll (pull) | Push stream / short poll | Push needs flow control and connection tracking; short poll wastes DB time and adds latency |
| Queue | Postgres + SKIP LOCKED | Kafka / Redis / SQS | Must enqueue atomically with the event (dual-write problem) |
| Fencing | Per-lease token | Attempt number only | A token can't be guessed or reused across lease cycles |
| Retry record | Same row, no event | New row + event per attempt | History bloat replayed on every workflow task |
| Wake-up | In-process condition + re-check | Postgres LISTEN/NOTIFY | Node-local is enough for one node; NOTIFY is planned for M6 |
| gRPC server | Plain grpc-java | Spring gRPC starter | About 50 lines of wiring, no hidden behavior |
| History on the wire | JSON attributes | Typed proto per event | Two schemas to keep in sync |

## Known gaps (deliberately deferred)
- No determinism checking in the testkit yet (that's M3).
- Workers can't cancel activities or read cancellation from heartbeat responses (M4, with cancellation).
- Force-closed calls at the end of the shutdown grace period get `INTERNAL` rather than a cleaner `UNAVAILABLE`.
- Payload size limits rely on gRPC's 4MB default; there's no explicit limit yet.

## Interview questions

**1. A worker picks up a task and then its machine loses power. Walk me through how the system recovers.**
The task row is `LEASED` with a `lease_expires_at`: the start-to-close timeout, or the heartbeat timeout if that's shorter. Every engine node runs a lease reaper that scans for expired leases without locking, then re-checks each candidate under the workflow's row lock with the lease token. For an activity, it applies the retry policy. If retries remain, the same row goes back to `PENDING` with `attempt+1` and a backoff delay, with no history event. If not, it appends `ActivityTaskTimedOut` and schedules a workflow task so the workflow code can react. For a workflow task, it appends `WorkflowTaskTimedOut` and schedules a new one; replay makes that safe, because the next worker rebuilds the workflow's state from history. Detection takes at most the lease length plus the reaper interval. That's why long activities should heartbeat.

**2. What's a fencing token, and why isn't a lease expiry time enough on its own?**
An expiry tells the *engine* when to give the task to someone else, but the original worker doesn't know it lost the lease. It might have been in a 40-second GC pause. When it wakes up, it will try to complete the task. A fencing token is a unique value issued with each lease, and completion must present the current one. My activity retries reuse the same task row, so after re-leasing, the row is `LEASED` again by attempt 2. Only the token distinguishes the zombie from the legitimate worker. I have a test for exactly that scenario, and I verified it fails if I remove the token check.

**3. How do multiple workers pull from the same Postgres table without stepping on each other?**
`SELECT … FOR UPDATE SKIP LOCKED LIMIT 1` inside a transaction that then marks the row `LEASED`. `FOR UPDATE` locks the row; `SKIP LOCKED` makes other pollers skip rows that are already locked instead of waiting on them. So N concurrent pollers each get a different task, with no blocking and no double delivery. A partial index on `(task_queue, kind, visible_at) WHERE status = 'PENDING'` keeps the scan cheap even with millions of completed rows. I tested it with 8 concurrent polls against 8 tasks and asserted 8 distinct results.

**4. Why add jitter to exponential backoff?**
Exponential backoff alone still synchronizes clients. If an LLM API goes down and 1,000 activities fail at the same moment, they all retry at +1s, then +2s, then +4s, together, and each retry wave hits the recovering service as a spike. Multiplying each delay by a random factor (±20% here) spreads the waves out. I apply jitter after the cap, so even activities stuck at the maximum interval stay desynchronized.

**5. If an activity completes while the workflow code is being replayed, how do you avoid two workers running the same workflow at once?**
There is at most one outstanding workflow task per workflow. When the activity completes, the engine appends `ActivityTaskCompleted` and notices that a workflow task is already *started*, so it doesn't schedule another. Instead, the state records that the in-flight worker's history is stale. When that worker completes its task, the decider appends exactly one follow-up `WorkflowTaskScheduled`, and the next worker sees both results. It's enforced in a pure reducer, unit-tested without a database, plus an integration test asserting zero pending workflow tasks while one is in flight, then exactly one afterwards.

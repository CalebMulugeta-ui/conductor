# Conductor: Specification

Conductor is a durable workflow engine for long-running, failure-prone work, AI agent tasks in particular. It is modeled on Temporal and deliberately much smaller. A workflow is ordinary code made of steps. Every step's outcome is stored in an append-only **event log**. If a worker or an engine node dies, execution picks up from the last recorded event and no completed step runs again.

This document is the source of truth for architecture, data model and milestone acceptance criteria. When the design changes, update this file in the same commit as the code.

---

## 1. Goals and non-goals

### Goals
- **Durability.** A workflow that has started eventually reaches a terminal state, even when workers or engine nodes crash. No accepted state transition is lost.
- **Exactly-once workflow state transitions.** Each history event is recorded exactly once, and every workflow completes exactly once.
- **At-least-once activities, with idempotency support.** Activities (side effects) may run more than once after a crash. Conductor gives each one a stable idempotency key so it can deduplicate. (Exactly-once *side effects* are impossible in general; see §6.4.)
- Retries with exponential backoff, timeouts, sagas with compensation, durable timers and human-approval signals.
- Language-agnostic workers over gRPC, with a first-class Python SDK.
- Horizontally scalable stateless engine nodes coordinated only through PostgreSQL.
- Observable (traces, metrics, dashboard) and deployable (Helm, Terraform).

### Non-goals (explicitly out of scope)
- Multi-tenancy, namespaces, authn/authz (the API is unauthenticated; a deployment would add it at the gateway).
- Workflow code versioning/patching, child workflows, continue-as-new, sticky worker caches. Each is described in §10 as a known limitation with the standard fix.
- Cross-region replication.

---

## 2. Core concepts

| Term | Meaning |
|---|---|
| **Workflow** | Deterministic orchestration code (`@workflow`). It decides *what* happens next and performs no I/O itself. |
| **Activity** | A single step that does real work and side effects (`@activity`), e.g. an LLM call, an HTTP request, a DB write. It may fail and be retried. |
| **Workflow execution** | One run of a workflow, identified by a `workflow_id`. |
| **History** | The ordered, append-only list of events for one execution. The source of truth. |
| **Task** | A unit of work handed to a worker. Two kinds: **workflow task** ("run your workflow code against this history and tell me the next commands") and **activity task** ("run this activity with this input"). |
| **Command** | What a workflow task produces: `ScheduleActivity`, `StartTimer`, `CompleteWorkflow`, `FailWorkflow`. |
| **Task queue** | A named queue that workers poll (e.g. `research-agent`). It routes tasks to the workers that host the matching code. |
| **Lease** | A time-bounded claim that one worker holds on a task. It is renewed by heartbeats, and it expires so the task can be redelivered when the worker dies. |
| **Signal** | An external message delivered to a running workflow (e.g. `approve`). |

---

## 3. Architecture

```
            REST (JSON)                              gRPC (protobuf, long-poll)
 Client ───────────────────►┌────────────────────────┐◄──────────────────── Worker (Python SDK / Java testkit)
 (curl, UI, SDK client)     │     Engine node (N×)   │   PollWorkflowTask      ├─ workflow code (replayed)
                            │  Spring Boot, stateless│   PollActivityTask      └─ activity code (side effects)
                            │                        │   Heartbeat / Complete / Fail
                            │  ┌──────────────────┐  │
                            │  │ API layer        │  │  REST controllers, gRPC service
                            │  ├──────────────────┤  │
                            │  │ Engine core      │  │  history state machine, command
                            │  │ (pure Java)      │  │  validation, retry/timeout policy
                            │  ├──────────────────┤  │
                            │  │ Persistence      │  │  JDBC, one transaction per transition
                            │  ├──────────────────┤  │
                            │  │ Background       │  │  lease reaper, timer firer,
                            │  │ scanners         │  │  outbox relay (M6)
                            │  └──────────────────┘  │
                            └───────────┬────────────┘
                                        │ SQL (SKIP LOCKED queues, row locks)
                                ┌───────▼────────┐          ┌──────────┐
                                │  PostgreSQL    │──outbox─►│  Kafka   │ (M6) workflow-events topic
                                │ events, tasks, │  relay   └──────────┘
                                │ timers, outbox │
                                └────────────────┘
```

### 3.1 Key architectural decision: workflow-as-code with deterministic replay

Workflow code runs **in the worker**, not in the engine. The engine never executes user code. It stores history, hands out tasks and validates the commands it gets back. Every time something happens (an activity completes, a timer fires, a signal arrives), the engine schedules a **workflow task**. A worker picks it up, re-runs the workflow function from the top against the full history, and returns whatever new commands the code produces.

Replay works because each SDK call such as `await execute_activity(...)` gets a deterministic sequence number. During replay, when history already holds a result for sequence *n*, the SDK returns it immediately without calling anything. When it doesn't, the SDK emits a `ScheduleActivity(seq=n)` command and suspends the workflow.

**Why this design:**
- Workflows are plain Python/Java code (loops, `if`, `try/except`), not a JSON DSL. Sagas become a `try/except` that runs compensations.
- The engine stays language-agnostic and small. It is a history store plus a task dispatcher.
- Crash recovery works the same way as normal execution: a new worker replays the history. No separate recovery code path is needed, so the recovery logic gets exercised on every workflow task.

**Alternatives considered:**
- *Declarative DAG/state machine (AWS Step Functions, Argo).* Simpler engine and no determinism constraints, but control flow is limited, and dynamic agent loops ("call the LLM until it says done") are awkward to express.
- *Checkpointing the workflow's in-memory state (serializing coroutines/stacks).* Fragile across code changes and language-specific.

**Cost of this choice:** workflow code must be deterministic. It may not read the clock, generate randomness or do I/O directly; the SDK provides `workflow.now()`, `workflow.random()` and `workflow.sleep()`. On replay, the engine and SDK detect non-determinism by comparing emitted commands with recorded events (§6.5).

### 3.2 Components

| Component | Module | Responsibility |
|---|---|---|
| Engine core | `conductor-core` | Pure Java, no Spring, no I/O. Event and command types, the `WorkflowState` reducer (events → state), command validation, the retry backoff calculator, timeout rules. Unit-tested exhaustively. |
| Protocol | `conductor-proto` | `.proto` definitions and generated Java stubs. The Python SDK generates from the same files. |
| Engine server | `conductor-server` | Spring Boot app: REST API, gRPC `WorkerService`, JDBC repositories, Flyway migrations, background scanners, metrics/tracing. |
| Java testkit | `conductor-testkit` | A minimal Java worker SDK (sequential workflows plus activities) used to drive integration and fault-injection tests before the Python SDK exists. |
| Python SDK | `sdk-python/` | `@workflow` / `@activity` decorators, replay engine, worker loop, client. Not a Maven module. |
| Load generator | `conductor-server/src/test/.../chaos/LoadBenchmarkIT` (M9) | Opt-in (`-Dbench=true`) closed-loop benchmark: starts real engine JVMs and in-process workers, records throughput, latency and recovery time to CSV. Lives with the other multi-JVM tests because it reuses their engine-process and worker harness. |
| Deployment | `deploy/` | `docker-compose.yml`, Dockerfiles, Helm chart, Terraform. |

**Why four Maven modules and not more:** `core` stays separate so the domain logic is provably free of framework and database dependencies, and its tests run in milliseconds. `proto` stays separate because generated code is shared by the server and the testkit. Persistence lives in `server`, because splitting it out adds wiring and no isolation benefit at this size.

### 3.3 Threading model
- Java 21 **virtual threads** are on for Spring MVC (`spring.threads.virtual.enabled=true`) and for the gRPC server executor.
- Long-polls (`PollActivityTask` blocks up to 30s waiting for work) are the reason this matters. With platform threads, 1,000 idle pollers would pin 1,000 OS threads. Virtual threads make a blocked poll cost a few KB, so the code stays simple and blocking (no reactive stack).
- Caveat we must respect: avoid `synchronized` around blocking I/O. On JDK 21 that pins the carrier thread (fixed in JDK 24). Use `ReentrantLock` instead.

---

## 4. Data model (PostgreSQL)

All state changes for one workflow happen in a **single database transaction**: append events, update the execution row, create/complete tasks, and (M6) write outbox rows. That transaction is the whole correctness argument. Either the transition happened completely or it didn't happen at all.

All timestamps come from the database clock (`now()`), never from node clocks. With multiple engine nodes, clock skew between machines would otherwise cause early or late timeouts.

### 4.1 Tables

```sql
-- One row per workflow execution. Holds the current derived state for fast reads and for locking.
workflow_executions (
  workflow_id          text PRIMARY KEY,          -- client-supplied business id or generated UUID
  workflow_type        text NOT NULL,
  task_queue           text NOT NULL,
  status               text NOT NULL,             -- RUNNING | COMPLETED | FAILED | CANCELED
  input                jsonb,
  result               jsonb,
  failure              jsonb,
  next_event_seq       bigint NOT NULL,           -- next history sequence number to assign
  workflow_task_open   boolean NOT NULL,          -- a workflow task is scheduled or in flight
  needs_workflow_task  boolean NOT NULL,          -- new events arrived while a workflow task was in flight
  created_at           timestamptz NOT NULL,
  updated_at           timestamptz NOT NULL,
  closed_at            timestamptz
)

-- Append-only event log. The source of truth; workflow_executions is a cache of it.
workflow_events (
  workflow_id   text NOT NULL REFERENCES workflow_executions,
  seq           bigint NOT NULL,                  -- 1, 2, 3 … contiguous per workflow
  event_type    text NOT NULL,
  attributes    jsonb NOT NULL,
  created_at    timestamptz NOT NULL,
  PRIMARY KEY (workflow_id, seq)                  -- uniqueness = no duplicate/forked history
)

-- Work queue for both task kinds, polled with FOR UPDATE SKIP LOCKED.
tasks (
  task_id             bigserial PRIMARY KEY,
  workflow_id         text NOT NULL,
  kind                text NOT NULL,              -- WORKFLOW | ACTIVITY
  task_queue          text NOT NULL,
  scheduled_event_seq bigint NOT NULL,            -- seq of the *TaskScheduled event that created it
  activity_seq        bigint,                     -- SDK command seq the activity belongs to
  activity_type       text,
  input               jsonb,
  status              text NOT NULL,              -- PENDING | LEASED | COMPLETED
  attempt             int NOT NULL DEFAULT 1,
  visible_at          timestamptz NOT NULL,       -- not pollable before this (retry backoff)
  leased_at           timestamptz,                -- DB time of the latest lease (schedule-to-start metric, M7)
  lease_token         uuid,                       -- fencing token, new on every lease
  lease_owner         text,                       -- worker identity, for debugging
  lease_expires_at    timestamptz,                -- start-to-close or heartbeat deadline
  last_heartbeat_at   timestamptz,
  heartbeat_details   jsonb,                      -- progress checkpoint from the activity
  schedule_to_close_deadline timestamptz,         -- overall deadline across all attempts
  options             jsonb NOT NULL,             -- retry policy + timeouts
  last_failure        jsonb,
  trace_context       jsonb,                      -- the workflow's W3C trace context, copied from its start (M7)
  created_at          timestamptz NOT NULL
)
-- UNIQUE (workflow_id, scheduled_event_seq): one task per scheduling event, never a duplicate.
-- Partial indexes keep queue scans fast as completed rows accumulate:
--   (task_queue, kind, visible_at) WHERE status = 'PENDING'
--   (lease_expires_at)            WHERE status = 'LEASED'

-- Durable timers (M4). A scan index only: history (TimerFired/TimerCanceled) is the source of truth,
-- and every status change happens in the same transaction as the matching event.
timers (
  workflow_id       text NOT NULL REFERENCES workflow_executions,
  timer_seq         bigint NOT NULL,
  started_event_seq bigint NOT NULL,              -- seq of the TimerStarted event
  fire_at           timestamptz NOT NULL,         -- TimerStarted's DB time + duration
  status            text NOT NULL,                -- PENDING | FIRED | CANCELED (also CANCELED when the workflow closes)
  PRIMARY KEY (workflow_id, timer_seq)
)  -- index (fire_at) WHERE status = 'PENDING'

-- Transactional outbox for Kafka (M6, §4.4). One row per appended event, written in the same transaction.
-- A pointer, not a copy: the relay joins workflow_events. Deleted once Kafka acknowledges, so the table
-- holds only the unpublished backlog.
event_outbox (
  id           bigserial PRIMARY KEY,               -- publish order; within a workflow it follows seq
  workflow_id  text NOT NULL,
  seq          bigint NOT NULL
)
```

### 4.2 Why these choices
- **Plain JDBC (`JdbcClient`), not JPA/Hibernate.** Event sourcing is append-only inserts and hand-tuned queue queries (`SKIP LOCKED`, `ON CONFLICT`, partial indexes). An ORM's dirty checking and entity caching add nothing here and hide the SQL the correctness argument depends on.
- **`jsonb` for event attributes, not protobuf bytes.** History stays readable and queryable in `psql` (`attributes->>'activityType'`), which matters a lot while debugging. The cost is larger rows. The schema is enforced in Java by typed event records.
- **The queue in Postgres, not in Kafka or Redis.** Tasks must be created *in the same transaction* as the events that cause them. If the queue lived elsewhere, we'd need two-phase commit or an outbox just to enqueue work, which is exactly the dual-write bug durable engines exist to avoid. `FOR UPDATE SKIP LOCKED` lets many pollers dequeue concurrently without blocking each other. Kafka is used only for *publishing* events to outside consumers (M6), via an outbox.
- **One transition primitive: decide, then evolve.** `EventStore.transition(workflowId, decider)` locks the execution row, replays history into `WorkflowState`, asks the decider (a function `state → new events`) what happens next, validates each new event by applying it to the state (`WorkflowState.apply` throws on an illegal transition), then inserts the events, creates the tasks they imply and updates the projection. Every feature (task completion, timers, signals) is a new decider, not a new write path.
- **Lock ordering.** Transitions lock the workflow row first, then any task row (inside the decider). The one exception is workflow-task polling, which must find a task first (`SKIP LOCKED`) and then lock its workflow. That can't deadlock, because nothing holding a workflow lock waits on a `PENDING` workflow-task row: fenced operations only match `LEASED` rows, and a new workflow task is only inserted when none is open. The lease reaper and timer firer scan without locks and re-check each row under the workflow lock, so they follow the normal order. They take that lock with `SKIP LOCKED` (`EventStore.tryTransition`): a workflow another node is already handling is skipped until the next pass instead of waited for (§6.10).
- **A row lock on `workflow_executions` per transition (pessimistic).** Every transition begins with `SELECT … FOR UPDATE` on the execution row, so transitions for one workflow are serialized while different workflows run fully in parallel. *Alternative:* optimistic concurrency with a `version` column and retry on conflict. That is better under low contention but needs retry loops everywhere. Per-workflow contention is low and the lock is held for milliseconds, so the simpler pessimistic version wins. The `(workflow_id, seq)` primary key is a second safety net: a bug that tried to write a duplicate event would fail loudly instead of forking history.

### 4.3 History event types

| Event | Key attributes | Written when |
|---|---|---|
| `WorkflowExecutionStarted` | type, input, task_queue, trace context | start API call |
| `WorkflowTaskScheduled` | | something needs the workflow to make progress |
| `WorkflowTaskStarted` | worker identity | a worker polls it |
| `WorkflowTaskCompleted` | scheduled/started seq | a worker returns commands |
| `WorkflowTaskFailed` / `WorkflowTaskTimedOut` | cause | worker error / lease expiry |
| `ActivityTaskScheduled` | seq, activity_type, input, options | `ScheduleActivity` command |
| `ActivityTaskCompleted` | scheduled seq, result, attempt | final success |
| `ActivityTaskFailed` | scheduled seq, failure, attempt | retries exhausted or non-retryable error |
| `ActivityTaskTimedOut` | scheduled seq, timeout type | schedule-to-close exceeded |
| `TimerStarted` | timer seq, duration | `StartTimer` command (fire time = this event's DB time + duration) |
| `TimerFired` | timer seq | the timer firer found it due |
| `TimerCanceled` | timer seq | `CancelTimer` command |
| `SignalReceived` | name, payload, optional client request id | signal API call |
| `WorkflowExecutionCompleted` / `Failed` / `Canceled` | result / failure | terminal command |

**Intermediate activity attempts are not history events.** Failed attempts that will be retried are tracked in the `tasks` row (`attempt`, `last_failure`), and only the final outcome lands in history. This is what Temporal does: a flaky activity retried 50 times would otherwise bloat the history that every workflow task replays. Attempt details stay visible through the API and metrics.

### 4.4 Transactional outbox and the Kafka event stream (M6)
Outside systems (analytics, audit, a UI) can follow workflow history on the Kafka topic `conductor.workflow-events` instead of polling the REST API.

- **The dual-write problem.** A transition can't commit to Postgres *and* Kafka atomically. Publishing after the commit loses the event if the node dies in between; publishing before it can announce a transition that then rolls back. So every transition also inserts one `event_outbox` row per event **in the same transaction**, and a relay publishes those rows afterwards. Committed means it will be published; rolled back means it never existed.
- **The write is unconditional.** Every node writes outbox rows, whatever its configuration. `conductor.outbox.enabled` only decides whether a node runs the relay. An earlier version gated the write too, and a node configured without it (in production, an old pod during the rollout that turns the outbox on) silently committed events that were never published. The full test suite caught it.
- **The relay** (every node runs one if enabled) publishes in batches; each batch is one transaction:
  1. `pg_try_advisory_xact_lock(key)`: if another node holds it, do nothing this pass. One relay at a time, cluster-wide, with no leader election: the lock dies with its holder's connection, so a crashed relay is replaced on any other node's next pass.
  2. Read the oldest rows in `id` order (joined to `workflow_events`).
  3. Publish and wait for the broker's acknowledgement (`acks=all`).
  4. Delete the rows and commit.
  A failure anywhere before the commit leaves the rows for the next pass. **Delivery is at-least-once**: a batch the broker partly acknowledged is sent again whole, so consumers must deduplicate on `(workflowId, seq)`.
- **Per-workflow order.** Records are keyed by `workflow_id`, and Kafka orders records within a partition, so one workflow's events land in one partition in order. Upstream of Kafka: transitions on one workflow are serialized by its row lock, so event *n+1*'s outbox row is only inserted after event *n*'s transaction committed. Within a workflow, ids grow with seq, and publishing in id order preserves it. The single relay matters for the same reason: two relays sending different batches concurrently could let event 6 overtake event 5. The producer runs with `enable.idempotence=true`, so its own retries can't duplicate or reorder records within a partition.
- **Why delete rows instead of tracking "highest id published".** Ids are assigned at insert time, but transactions commit in any order: a transaction holding id 10 can commit after id 11 was already published. A cursor would skip id 10 forever. With deletion, "unpublished" simply means "still in the table". `OutboxIT.rowsThatCommitAfterLaterRowsWerePublishedAreStillPublished` fails against a cursor-based relay.
- **Why a pointer, not a payload copy.** The event row is written in the same transaction anyway; copying it would double the hot-path writes. The relay pays a primary-key join instead.
- **Message:** key = workflow id, value = `{"workflowId", "seq", "eventType", "timestamp", "attributes"}`, the same shape as the REST history.
- **Alternatives:** log-based change data capture (Debezium reading the Postgres WAL) avoids the extra row and the polling, but adds Kafka Connect and replication-slot operations. Publishing straight from the request thread has the dual-write problem. A relay per hash range of `workflow_id` (each with its own advisory lock) would scale publishing past one node; not needed at this size (§10).

---

## 5. Protocols

### 5.1 Public REST API (`/api/v1`)

| Method | Path | Behavior |
|---|---|---|
| `POST` | `/workflows` | Body `{workflowId?, workflowType, taskQueue, input}`. Returns `201` with the execution. **Idempotent:** if `workflowId` already exists with the same type and queue, it returns `200` with the existing execution, so clients can safely retry a start after a network timeout. The same id with a different type or queue is `409`. |
| `GET` | `/workflows/{id}` | Status, result/failure and timestamps. `404` if unknown. |
| `GET` | `/workflows/{id}/history` | Full event list (debugging, demo, tests). |
| `POST` | `/workflows/{id}/signals/{name}` | M4. Optional JSON body = payload. Appends `SignalReceived` and wakes the workflow. `202` when recorded. **Idempotent with an `Idempotency-Key` header:** a retry whose key is already in history records nothing and returns `200`, even if the workflow has closed since. Otherwise `409` if the workflow is closed, `404` if unknown. |
| `POST` | `/workflows/{id}/cancel` | M4 stretch, not built yet. |

Errors use RFC 9457 `application/problem+json` (Spring's `ProblemDetail`).

### 5.2 Worker gRPC protocol (`conductor.v1.WorkerService`)

```protobuf
service WorkerService {
  rpc PollWorkflowTask(PollWorkflowTaskRequest)   returns (PollWorkflowTaskResponse);
  rpc CompleteWorkflowTask(CompleteWorkflowTaskRequest) returns (CompleteWorkflowTaskResponse);
  rpc FailWorkflowTask(FailWorkflowTaskRequest)   returns (FailWorkflowTaskResponse);

  rpc PollActivityTask(PollActivityTaskRequest)   returns (PollActivityTaskResponse);
  rpc RecordActivityHeartbeat(HeartbeatRequest)   returns (HeartbeatResponse);
  rpc CompleteActivityTask(CompleteActivityTaskRequest) returns (CompleteActivityTaskResponse);
  rpc FailActivityTask(FailActivityTaskRequest)   returns (FailActivityTaskResponse);
}
```

- **Long polling.** A `Poll*` call blocks up to 30s (configurable) until a task is available, then returns an empty response. That gives near-instant dispatch without a push channel and without workers hammering the DB. A waiting poll is woken when new work commits on its queue: by an in-memory signal for work committed on the same node, and by Postgres `LISTEN/NOTIFY` for work committed on another node (M6). The transaction that creates a task runs `pg_notify('conductor_tasks', 'KIND/queue')`, which Postgres delivers only on commit; each node `LISTEN`s on one dedicated connection and wakes its local polls. A periodic re-check (1s) is the backstop for a missed notification, e.g. while the listener reconnects (it then wakes every poll once). **One wake-up per task, not a herd** (M9): a notification wakes *one* waiting poll on that queue, not all of them. Waking all of them made every waiting poll borrow a DB connection to race for one task, and all but one found nothing. One transaction can create several tasks for the same queue, though, and Postgres collapses identical `NOTIFY` payloads within a transaction into one. So a poll that *does* lease a task passes the baton: it wakes one more waiter before returning, and that poll finds the next task or goes back to sleep. A poll whose caller disconnected passes its wake-up on in the same way, since it may have consumed one meant for a task. Wake-all is kept for listener reconnects and shutdown, where every poll must look. Measured in `docs/benchmarks.md`: cross-node dispatch p50 drops from 989.9 ms (re-check only) to 12.5 ms. Before every lease attempt the loop checks whether the caller is still connected (gRPC context cancellation). Otherwise a worker that died mid-poll would leave a "ghost" poll that leases the next task to nobody, and the task would wait out a whole lease timeout.
- **Task token.** An opaque `bytes` field that encodes `(task_id, lease_token)`. Every `Complete`/`Fail`/`Heartbeat` must present it.
- **History is sent with JSON attributes** (`HistoryEvent{seq, event_type, timestamp, attributes_json}`), the engine's canonical event encoding, so the 12 event schemas aren't duplicated in proto. **Commands are fully typed protobuf**, because they are input the engine must validate. Payloads must be valid JSON (`json/plain`), checked at the gRPC boundary.
- **Commands** (in `CompleteWorkflowTaskRequest`): `oneof { ScheduleActivity{seq, activity_type, input, task_queue, options}, StartTimer{seq, duration}, CancelTimer{seq}, CompleteWorkflow{result}, FailWorkflow{failure} }`. A `CancelTimer` for a timer that fired while the workflow task was in flight is accepted and records nothing (it lost the race; see §6.8). Cancelling a timer that never started is `INVALID_ARGUMENT`.
- **Trace context** (M7). Both poll responses carry `map<string,string> trace_context`: the W3C `traceparent` (and `tracestate`) stored at workflow start, copied onto every task row. The worker starts its span as a child of it, so its work joins the workflow's trace (§8). A map, not a fixed field, so another propagation format needs no proto change.
- **Payloads** are `{bytes data; string encoding}` with `encoding = "json/plain"` by default, so SDKs stay free to add other codecs later.
- **Errors** use gRPC status codes: `NOT_FOUND` for an unknown task, `FAILED_PRECONDITION` for a stale lease (the worker should drop the task), `INVALID_ARGUMENT` for a malformed command.
- **Workers retry reports.** A `Complete*`/`Fail*` call that fails with `UNAVAILABLE` (e.g. the engine is restarting) is retried for up to 30s. This is safe because reports are fenced: if an earlier try committed and only the response was lost, the retry is rejected with `FAILED_PRECONDITION` and dropped. Without it, an activity that finishes during an engine restart loses its result and runs again after its lease expires.
- **Why gRPC for workers and REST for clients:** the worker protocol is high-frequency, internal and polyglot, and benefits from strict schemas, generated stubs, HTTP/2 multiplexing and deadlines. The public API benefits from being `curl`-able and browser-friendly.

---

## 6. Execution semantics

### 6.1 Lifecycle of a workflow (happy path)
1. `POST /workflows` creates a single transaction: insert execution, append `WorkflowExecutionStarted` + `WorkflowTaskScheduled`, insert a `WORKFLOW` task.
2. A worker polls and gets the task plus the full history. The engine appends `WorkflowTaskStarted`.
3. The worker replays the workflow code. The first `execute_activity` call has no result in history, so the worker returns `[ScheduleActivity(seq=1)]`.
4. The engine runs one transaction: append `WorkflowTaskCompleted` + `ActivityTaskScheduled`, insert an `ACTIVITY` task.
5. An activity worker polls, runs the activity and calls `CompleteActivityTask`. The engine appends `ActivityTaskCompleted` + `WorkflowTaskScheduled` and inserts a `WORKFLOW` task.
6. Go back to step 2. Replay now returns the activity's result for seq 1 and the code advances. Eventually it emits `CompleteWorkflow`, and the engine appends `WorkflowExecutionCompleted` and marks the execution `COMPLETED`.

### 6.2 One workflow task at a time
A workflow has **at most one outstanding workflow task** (`workflow_task_open`). If an activity completes while a workflow task is in flight, the engine appends the event and sets `needs_workflow_task = true`. When the in-flight task completes, the engine immediately schedules another. This rules out two workers replaying the same workflow concurrently and producing conflicting commands.

### 6.3 Leases, fencing and crash detection
- Polling a task sets `status=LEASED`, a fresh `lease_token`, and `lease_expires_at = now() + min(start_to_close, heartbeat_timeout)`.
- A heartbeat extends `lease_expires_at` and may store `heartbeat_details`, so a retried activity can resume from its last checkpoint.
- An activity lease also records `attempt_deadline = start + start_to_close`. Heartbeats extend the lease but never past that deadline or the schedule-to-close deadline, and a heartbeat that arrives after the lease expired is refused.
- **Completion is fenced:** `SELECT … FOR UPDATE WHERE task_id = ? AND lease_token = ? AND status = 'LEASED'`, under the workflow lock. Zero rows updated means the lease was lost (the worker was presumed dead and the task re-leased), so the engine rejects the call with `FAILED_PRECONDITION`. This is the mechanism that stops a "zombie" worker, one that was only slow, from completing a task twice.
- The **lease reaper** (a background scanner on every node; it takes each workflow's lock with `SKIP LOCKED`, so nodes split the work instead of queueing on each other, §6.10) finds `LEASED` tasks whose `lease_expires_at < now()`:
  - Activity task: treated as a timeout failure and handed to the retry policy (§6.4).
  - Workflow task: append `WorkflowTaskTimedOut` and reschedule it as a new task row. Replay makes this safe.
- Why the token matters: a timed-out *workflow* task gets a new row, so a stale token already fails the `status = 'LEASED'` check. An *activity* retry reuses the same row, which is `LEASED` again by the next attempt, so the lease token is the only thing that separates a zombie attempt-1 worker from the attempt-2 worker. The integration test `zombieWorkerFromAnEarlierAttemptCannotCompleteTheRetry` fails if the token check is removed.

### 6.4 Retries, timeouts and delivery guarantees
- **Retry policy** (per activity, with defaults): `initial_interval=1s`, `backoff_coefficient=2.0`, `max_interval=100s`, `max_attempts=3` (0 = unlimited), `non_retryable_error_types=[]`.
- Delay for attempt *n* is `min(max_interval, initial_interval × coefficient^(n−1))`, with ±20% **jitter**. Jitter keeps a thousand activities that failed together (e.g. an LLM API outage) from all retrying in the same millisecond.
- A retry is the *same task row* with `attempt+1`, `status=PENDING` and `visible_at = now() + delay`. No history event is written (see §4.3).
- **Timeouts:**
  - `start_to_close`: the maximum duration of one attempt (lease length).
  - `heartbeat_timeout`: the maximum gap between heartbeats. It catches a dead worker on a 2-hour activity in seconds, not hours.
  - `schedule_to_close`: the overall deadline across all attempts. Exceeding it means `ActivityTaskTimedOut`, with no more retries.
  - Workflow task timeout: 10s by default.
- A retry that would start after the schedule-to-close deadline is not scheduled; the final failure is recorded instead.
- **Workflow tasks** that fail or time out are rescheduled with backoff (1s doubling to 60s, unbounded attempts), based on consecutive failures, so a bug in workflow code can't hot-loop. A completion whose commands the engine rejects (e.g. a reused activity seq) is recorded as `WorkflowTaskFailed{type: InvalidCommand}` and the worker gets `INVALID_ARGUMENT`.
- **Guarantees, stated precisely:**
  - Workflow history transitions: **exactly once** (transactional append + fencing + unique `(workflow_id, seq)`).
  - Workflow completion: **exactly once** (guarded by `status = 'RUNNING'` inside the locked transaction).
  - Activity execution: **at least once**. If a worker finishes the side effect and crashes before `CompleteActivityTask` reaches the engine, the activity will run again. The SDK exposes a stable idempotency key `"{workflow_id}/{activity_seq}"` so activities can deduplicate downstream (e.g. pass it as an `Idempotency-Key` header). No system can do better without the downstream system participating. That is the two-generals problem in practice.

### 6.5 Determinism and replay validation
On each workflow task the SDK replays from event 1. Each command the code emits during replay must match the recorded event at the same seq (same command type and same activity type/timer). A mismatch raises `NonDeterminismError`, the SDK reports `FailWorkflowTask`, and the workflow stays blocked (it is not silently corrupted) until fixed code is deployed. The engine checks command validity too: no scheduling an already-scheduled seq, no commands after a terminal command.

The testkit (M3) and the Python SDK (M5) check two things:
- **Same step at the same seq.** If history recorded activity type `charge` at activitySeq 1 and the code now calls `refund`, that is non-determinism.
- **Every recorded step is still reached.** If the code finishes (or blocks) before reaching an activitySeq that history already has, it took a different path.

Only the activity *type* is compared, not its input (Temporal does the same): inputs are usually built from recorded results, and comparing them would block harmless fixes to in-flight workflows. `NonDeterminismError` is an `Error`/`BaseException`, so workflow code's own `catch (Exception)` can't swallow it. The engine records `WorkflowTaskFailed{type: NonDeterminismError}` and retries the workflow task with the usual backoff, so the workflow resumes by itself once fixed code is deployed.

### 6.6 Sagas and compensation (M4)
Sagas are an **SDK-level pattern, not an engine feature**, because workflow-as-code already provides control flow:

```python
saga = Saga()
try:
    booking = await workflow.execute_activity(book_flight, req)
    saga.add_compensation(cancel_flight, booking.id)
    await workflow.execute_activity(charge_card, req)
except ActivityError:
    await saga.compensate()   # runs compensations in reverse order, each durably retried
    raise
```

Compensations are ordinary activities, so they get the same retries and crash safety. The list of registered compensations needs no persistence: replay rebuilds it by re-running the same `add_compensation` calls, and finished compensations return their recorded results. Compensations run newest-first. One that fails for good does **not** stop the rest (an un-refunded charge would be worse than a reported failure); the failures are raised together afterwards (`CompensationFailedException` in the Java testkit). *Alternative:* engine-level compensation declared per step (the Step Functions style). That would be needed for a DSL engine but is redundant here.

### 6.7 Durable timers (M4)
`workflow.sleep(timedelta(days=1))` emits `StartTimer`. The engine appends `TimerStarted` and inserts a `timers` row in the same transaction. `TimerStarted` records the *duration*, not an absolute time: the fire time is the event's database timestamp plus the duration, so deciders stay free of clocks and the fire time still follows from history.

The **timer firer** runs on every node. It reads due `PENDING` rows *without locks*, then fires each in its own transition under the workflow lock: `TimerFired` + a workflow task (or the follow-up rule of §6.2 if one is in flight). Firing is idempotent: if the timer is no longer open (another node fired it, it was cancelled, the workflow closed), the decider returns nothing, and the reducer would reject a second `TimerFired` anyway. That is why the scan needs no `SKIP LOCKED`, and locking the timer row first would break the workflow-row-first lock order (§4.2). This is the same pattern as the lease reaper.

While a timer is pending, nothing runs in memory, so a 30-day sleep survives every restart, and a timer that comes due while no node is running fires on the first scan after one starts. Closing a workflow cancels its pending timer rows. Firing precision is bounded by the scan interval (`conductor.timers.interval`, default 1s), which is acceptable for workflow-scale delays.

### 6.8 Human approval / signals (M4)
`POST /signals/approve` appends `SignalReceived` and wakes the workflow. Signals that arrive before the workflow waits for them are buffered in history and not lost. Successive waits for the same name consume signals in history order.

`wait_for_signal("approve", timeout=timedelta(hours=24))` resolves deterministically:
- **The race is decided by history order**, never by when the code runs: the next unconsumed matching signal wins if it is recorded before the timeout's `TimerFired`, otherwise the wait times out. A run that sees neither just blocks without committing to an outcome, so every replay of the same history makes the same choice. This holds even for a signal recorded *before* `TimerStarted` (it arrived while the task that started the timer was in flight).
- **The wait always claims a seq for its timeout timer**, even when the signal is already there and no timer is started. Otherwise the seqs of later steps would depend on *when* the signal arrived, and a replay after a late signal would number the next activity differently from the original run.
- When the signal wins and the timer is still pending, the SDK emits `CancelTimer`, so the timeout doesn't wake the workflow later. If the timer fires while that task is in flight, the engine drops the cancel (§5.2); replay sees `TimerFired` after the signal and never sends it again.

`ReplayVerifier` (testkit) checks this directly: it re-runs the workflow on every past workflow task's history prefix and requires exactly the commands that were recorded.

### 6.9 Failure model and how it is tested (M3)
The engine's claims are tested by killing things, not by reasoning alone:

| Fault | How it is injected | What must happen |
|---|---|---|
| Worker dies holding a workflow task | testkit `FaultInjector` at `WORKFLOW_TASK_RECEIVED`: the worker drops its connection without reporting | the lease expires, `WorkflowTaskTimedOut`, another worker replays; completed activities are not re-run |
| Worker dies before running an activity | `ACTIVITY_RECEIVED` | lease expires, retry as attempt 2 |
| Worker dies after the side effect, before reporting | `ACTIVITY_EXECUTED` | the activity runs again (at-least-once); the stable idempotency key lets the downstream system deduplicate |
| One of three engine nodes dies for good (M6) | `MultiNodeIT`: three engine JVMs, the victim's activities frozen after their side effect so work is provably in flight through it, then SIGKILL; it is never restarted | the survivors' reaper expires the orphaned leases and their workers run the retries; every workflow completes exactly once and every event still reaches Kafka |
| Engine node dies | the engine runs as a separate JVM, killed with `destroyForcibly()` (SIGKILL / TerminateProcess), then restarted on the same database | uncommitted transactions roll back; leases granted before the crash stay valid (they live in Postgres, not in the node); workers reconnect and resume |
| Code changed under a running workflow | worker deployed with different code | `NonDeterminismError`, workflow blocked until fixed code is deployed |

The engine is killed as a *process*, not by closing a Spring context, because a context close is a graceful shutdown: in-flight calls finish and nothing is lost, which is exactly the case that doesn't need testing.

The **chaos test** runs 200 workflows while workers crash with 3% probability at every fault point and the engine is killed three times (once while workflows are still being started). Its oracle is `HistoryInvariants` in `conductor-core`, which re-derives the history rules (contiguous seqs, one start, one terminal event, command batches, one open workflow task, one outcome per activity) *without* using the `WorkflowState` reducer, then also replays with the reducer. An oracle that only reused the reducer would share its bugs, because the engine already validated every event with it before writing.

### 6.10 Running several engine nodes (M6)
Engine nodes keep no state of their own. Everything they coordinate through is in Postgres, so adding a node needs no membership protocol and no leader election:

| Concern | Mechanism | Tested by |
|---|---|---|
| Two nodes dispatching the same task | `FOR UPDATE SKIP LOCKED` dequeue + lease in one transaction; every report fenced by the lease token | `MultiNodeIT.noTaskIsDispatchedTwiceAcrossThreeNodes`: with no faults, every activity runs exactly once across 3 nodes (with the dequeue's `FOR UPDATE SKIP LOCKED` removed, activities ran up to 9 times) |
| Two nodes changing one workflow | the workflow row lock (`FOR UPDATE`) around every transition; unique `(workflow_id, seq)` | `EventStoreIT`, the chaos test |
| Background scanners (lease reaper, timer firer) on N nodes | each item re-checked under the workflow lock, so a duplicate is harmless; the lock taken with `SKIP LOCKED`, so nodes split the due list instead of walking it in lockstep, each replaying histories only to find the work done | `ScannerSkipLockedIT`; `MultiNodeIT` asserts each timer fires exactly once with 3 nodes' firers racing |
| A node dies | its leases, timers and outbox rows live in Postgres; the survivors' reaper expires its leases | `MultiNodeIT.killingANodeLosesNothing` |
| Work committed on node A, poll waiting on node B | `LISTEN/NOTIFY` (§5.2) | `CrossNodeWakeupIT` (30 s re-check, so the fallback can't mask a missing wake-up) |
| Event order on Kafka with N relays | one relay at a time via an advisory lock (§4.4) | `OutboxIT`, `MultiNodeIT` (consumes the topic) |

Clients and workers reach nodes through any load balancer. A request that fails on a dead node is retried on another: starts are idempotent on `workflowId`, signals on `Idempotency-Key`, and worker reports are fenced.

---

## 7. Python SDK design (M5)

### 7.1 API
- `@workflow.defn` on a class with an `async def run(...)`, and `@activity.defn` on functions (sync functions run in a thread pool, async functions on their own asyncio loop).
- Workflow API: `execute_activity` (returns a future; its seq is claimed at call time, so start order is the call order), `sleep`, `wait_for_signal(name, timeout=None)` (raises the built-in `TimeoutError` on timeout), `gather`, `info`, `now` (the time of the current task's `WorkflowTaskStarted`, identical on every replay). Activity API: `heartbeat(details)`, `info()` (attempt, idempotency key, last heartbeat details). `Saga` mirrors the testkit's (§6.6).
- Errors: `ActivityError(type, message)` reaches the workflow when an activity fails for good. `NonRetryableError(type, message)` raised by an activity skips its retry policy. **Raised by workflow code, it fails the workflow with that explicit `type`.** Any other exception fails it with the class name. Class names differ between languages (`ActivityError` vs `ActivityFailedException`), so an explicit type is the only failure type both SDKs agree on (the Java testkit does the same with `NonRetryableException`).

### 7.2 Replay driver
- Workflow coroutines are *not* run on asyncio. The SDK drives them with `coroutine.send()` on its own futures, so scheduling is fully deterministic (no event-loop timing, no real I/O). Awaiting an asyncio object fails the workflow task with `WorkflowUsageError`, not the workflow: that is a code bug, and a fixed deploy can carry on.
- **Replay runs in rounds, one per past completed workflow task.** In each round the driver delivers that task's new events in history order (resolving futures, buffering signals), runs the coroutine until everything is blocked, then compares the commands it produced with the command events recorded after that task's `WorkflowTaskCompleted`. A mismatch fails the workflow task with `NonDeterminismError` (non-retryable task failure; the workflow stays blocked until fixed code is deployed). Rounds matter: delivering all of history at once would let the code observe results "early" and take a path it never took live. One tolerated difference: a `CancelTimer` the code issued for a timer that had already fired before the task completed records nothing (§6.7), so it is dropped from the comparison.
- Failed or timed-out workflow tasks are not rounds: their commands were never recorded.

### 7.3 Worker and client
- Worker: thread-based poll loops per task kind. An activity concurrency slot is taken **before** polling (backpressure: a full worker stops taking tasks instead of queueing them locally). Long polls are cancellable so shutdown is immediate. Graceful shutdown (`shutdown()`, Ctrl+C, SIGTERM in the demo) stops polling and lets in-flight activities finish and report.
- Reporting a result retries on `UNAVAILABLE` for up to 30s (an engine restart). It is dropped on `FAILED_PRECONDITION`/`NOT_FOUND`: the lease was lost and another attempt owns the task (fencing, §6.3).
- Heartbeats are throttled to one call per quarter of the heartbeat timeout. A heartbeat answered with `FAILED_PRECONDITION` raises `LeaseLostError` in the activity so it can stop early.
- Client: a thin stdlib (`urllib`) REST wrapper: `start_workflow`, `describe`, `history`, `signal(..., idempotency_key=)` (True when recorded, False for a duplicate), `get_result` (raises `WorkflowFailedError`).
- Packaged with `pyproject.toml` (Python 3.11+), tested with `pytest`, stubs generated by `grpcio-tools` from `conductor-proto` (`scripts/gen_proto.py`). Integration tests run against the engine from Docker Compose (`--profile engine`) and skip when it is unreachable, except in CI (`CONDUCTOR_REQUIRE_ENGINE=1`).

### 7.4 Cross-language conformance
`conformance/scenarios.json` lists scenarios (chain, engine-side retries, signal beating its timeout, timeout, buffered signals, durable sleep, failed saga) with the **expected history trace** of each: the history without WorkflowTask* and `WorkflowExecutionStarted` events, one compact string per event. `ConformanceIT` (Java testkit) and `test_conformance.py` (Python) each implement the same workflows in their own idiom, drive them only through the public REST API, and must produce exactly that trace and result. This pins what a second SDK most easily gets subtly wrong: command order within a task, when a seq is claimed, how a cancelled timer and a buffered signal look.

### 7.5 Demo: AI research agent
`sdk-python/examples/research_agent/`: `ResearchAgent({topic})` → `draft_report` activity (the LLM step: heartbeats, 2s heartbeat timeout, 5 attempts) → `wait_for_signal("review", timeout=24h)` with payload `{approved, reviewer, notes}` → `publish` → `notify`. On rejection or timeout nothing is published. If `notify` fails for good after `publish`, a saga runs `unpublish` and the workflow fails with `PublishFailed`. The LLM defaults to a **deterministic mock** that writes one section at a time and checkpoints each in its heartbeat, so a retry resumes mid-draft. The real Claude API (`claude-opus-5-5`, streaming, server-side refusal fallback) runs only with `--llm claude` **and** credentials, because it costs money (ask before enabling). It does not checkpoint: a partial response can't be resumed.

---

## 8. Observability (M7)

Run it with `docker compose -f deploy/docker-compose.yml --profile engine --profile observability up -d`: Grafana on :3000 (anonymous viewer, the Conductor dashboard is the home page), Jaeger on :16686, Prometheus on :9091. Traces are **pushed** (engine and workers → OTel Collector over OTLP → Jaeger); metrics are **pulled** (Prometheus scrapes each node's `/actuator/prometheus` every 5s). Apps only know the Collector, so changing the trace backend is a Collector config change.

### 8.1 Metrics (Micrometer → Prometheus)

| Metric (Prometheus name) | Type | Labels | Meaning |
|---|---|---|---|
| `conductor_workflows_started_total` | counter | `workflow_type` | workflows started |
| `conductor_workflows_closed_total` | counter | `workflow_type`, `outcome` (completed/failed/canceled) | workflows closed |
| `conductor_activity_attempts_total` | counter | `activity_type`, `outcome` (completed/failed/timed_out) | every attempt, retried ones included (they write no history event, §4.3) |
| `conductor_leases_expired_total` | counter | `kind`, `task_queue` | tasks whose worker never reported back |
| `conductor_tasks_schedule_to_start_seconds` | histogram | `kind`, `task_queue` | `leased_at − visible_at`: how long ready work waited for a worker |
| `conductor_transition_seconds` | histogram | | one transition: lock, replay, decide, append |
| `conductor_tasks_pending` | gauge | `kind`, `task_queue` | ready tasks (`PENDING`, `visible_at <= now()`): queue depth |
| `conductor_tasks_oldest_pending_age_seconds` | gauge | `kind`, `task_queue` | age of the oldest ready task: the key "add workers" signal |
| `conductor_outbox_backlog` | gauge | | unpublished outbox rows (§4.4) |

- **Counted after commit.** Counters and the schedule-to-start timer are updated in a `TransactionSynchronization.afterCommit` hook, so a rolled-back transition counts nothing (tested by mutation: counting before commit fails `MetricsIT`).
- **Bounded labels only.** Types, queues, outcomes, never workflow or task ids: every label value combination is a separate time series in Prometheus.
- **Counters and histograms are per node; Prometheus sums them.** Histograms publish buckets, so `histogram_quantile` over `sum by (le)` gives a p99 across nodes. Averaging per-node p99s would not.
- **Gauges are cluster-wide.** A sampler (every 5s, `conductor.metrics.sample-interval`) queries the database, so every node reports the same value: aggregate them with `max`, not `sum`. A drained queue's series disappears instead of reporting a stale value.
- Time comes from the DB (`leased_at`, `visible_at`, `now()`), consistent with §6.3.
- Spring Boot's JVM, HTTP and Hikari pool metrics are exported too. The dashboard shows the DB pool.

### 8.2 Traces (OpenTelemetry)

- **One trace per workflow, for its whole life.** The W3C trace context of the start is stored in `WorkflowExecutionStarted.traceContext` and copied onto each task row (`tasks.trace_context`), so it survives restarts, other nodes and days of waiting. Every later span is parented to it.
- **The start span** (`start <Type>`) is a child of the caller's HTTP span if the request carried a `traceparent` (the Python client sends the current context), otherwise a new root.
- **Engine spans.** Each transition that appends events gets a span named after the closing event if there is one, else the first event (e.g. `ActivityTaskCompleted`), tagged `conductor.events` and `conductor.workflow_id`. It links to the span of the request that triggered it (a poll, a signal), which belongs to another trace.
- **Worker spans.** The worker gets the context in the poll response (§5.2) and starts `workflow <Type>` / `activity <type>` (kind CONSUMER, `conductor.attempt`) as its child. A failed attempt gets ERROR status, so retries are visible in Jaeger. Java testkit and Python SDK both use the W3C propagator explicitly.
- **Flat, not nested.** All spans are direct children of the start span. Nesting each step under the previous one would make a long workflow an unreadable staircase and gives no extra causal information.
- **Sampling** is decided once, at start (`CONDUCTOR_TRACE_SAMPLING`, default 1.0 in development). Every later span follows the stored decision, so a workflow is either traced completely or not at all.
- Spans are always created (log correlation needs the ids); they are exported only if `management.otlp.tracing.endpoint` is set.

### 8.3 Logs

- `LogContext` puts `workflow_id`, `task_id` and `traceId` in the MDC for the duration of a transition or a task report, and restores the previous values on close (scanner threads are reused). During a transition `traceId` is the **workflow's** trace id, read from the stored context, so a log line can be looked up in Jaeger.
- The compose engine logs Spring Boot structured JSON (`LOGGING_STRUCTURED_FORMAT_CONSOLE=logstash`); MDC entries become top-level fields. Local runs keep the readable console format.

## 9. Deployment (M8)

### 9.1 Images
- **Engine** (`deploy/engine.Dockerfile`): multi-stage. The JDK stage compiles with the Maven wrapper (a BuildKit cache mount keeps `~/.m2` between builds) and splits the boot jar into layers (dependencies, loader, snapshot dependencies, application); the runtime stage is `eclipse-temurin:21-jre` with those layers, so a code change ships only the application layer. No JDK or Maven needed on the host; compose and CI build the same image.
- **Demo worker** (`deploy/worker.Dockerfile`): `python:3.11-slim`, the SDK with the `otel` extra, and `examples/`. Mock LLM unless started with `--llm claude`.
- Both run as UID 10001. `.dockerignore` is an allowlist, so a new file stays out of every image unless added on purpose.

### 9.2 Helm chart (`deploy/helm/conductor`)
- **Engine Deployment**, 2 replicas by default (stateless nodes, §6.10).
  - Probes come from Spring Boot's groups: a startup probe (JVM start plus Flyway), liveness (doesn't check the DB, so a DB outage doesn't restart every node), and readiness.
  - Rolling updates use `maxUnavailable: 0`, and a 5 s `preStop` sleep lets kube-proxy stop routing to a pod before its JVM shuts down.
  - A PodDisruptionBudget keeps a node up during drains.
  - Flyway's own lock makes concurrent startup migrations safe.
- **One Service** serves REST (8080) and gRPC (9090). Settings live in a ConfigMap (the pods carry its checksum, so a change rolls them); the DB password is in a Secret or `database.existingSecret`.
- **Optional, for local clusters:** a single-pod Postgres StatefulSet (`postgresql.enabled`) and the demo worker (`worker.enabled`). No third-party chart dependency.
- **Hardening:** every pod runs as non-root, with a read-only root filesystem (an `emptyDir` on `/tmp`), no capabilities and the RuntimeDefault seccomp profile.
- **`helm test`** runs the demo workflow end to end inside the cluster, through the Service: start → draft → review timer → approval signal → publish → `COMPLETED`.
  - `deploy/kind/smoke-test.sh` creates a kind cluster, loads the images, installs the chart and runs the test, locally and in CI.
  - Checked by breaking the deployment: with the worker scaled to zero, the test fails.

### 9.3 Terraform (`deploy/terraform`)
- **VPC** over three AZs, three tiers: public (load balancers, NAT), private (nodes and pods), database (no internet route). One NAT gateway by default (`single_nat_gateway`).
- **EKS** (`terraform-aws-modules/eks` 21.x) with a managed node group in the private subnets, EKS access entries, and core add-ons.
- **RDS** Postgres 17: encrypted, 7-day backups, reachable only from the node security group, Multi-AZ optional, deletion protection on.
- **ECR** repositories with immutable tags and scan-on-push.
- **The same Helm chart**, applied with the Helm provider, with `postgresql.enabled=false` and RDS as the database.
- State goes in an encrypted S3 backend (commented template; it holds the DB password). The provider lock file is committed.
- **Only `terraform fmt`/`validate` are run (locally and in CI). `plan`/`apply` are never run without explicit approval, because they cost money.**

## 10. Known limitations (and the standard fixes)
| Limitation | Impact | Standard fix (not built) |
|---|---|---|
| Full history replayed on every workflow task | O(n²) work for very long workflows | Sticky execution (cache workflow state on the worker) |
| Unbounded history size | Large rows and slow replay | Continue-as-new |
| No code versioning | Changing workflow code breaks in-flight replays | `workflow.patched("id")` branching |
| Single Postgres primary | Write throughput ceiling, a single point of failure | Shard by `workflow_id`, Multi-AZ failover |
| Queue in Postgres, polls re-check every second | Some idle DB load per waiting poll (wake-ups themselves are pushed via `LISTEN/NOTIFY`) | A matching service holding polls in memory (Temporal) |
| `NOTIFY` takes a database-wide lock at commit, and every node is woken for every task | About 13% of throughput at saturation with 3 nodes (84.0 vs 96.3 workflows/s, `docs/benchmarks.md`); it pays off only at low load, where it cuts cross-node dispatch from ~1 s to ~12.5 ms | Batch or coalesce notifications, or notify only when a queue goes from empty to non-empty; turn it off (`conductor.poll.listen-notify=false`) for throughput-bound deployments and accept re-check latency |
| Throughput is bound by the connection pool: a transition holds a connection for about a dozen sequential statements, each a network round trip | One node with the default 10 connections saturates at ~68 workflows/s on the dev machine; 30 connections give ~97 (`docs/benchmarks.md`) | Size the pool to the database (and put PgBouncer in front when nodes multiply); fewer round trips per transition (combine statements, a stored procedure, pipelining); group commit of many transitions |
| About 7 connection acquisitions per transition at low load (10.6 before the M9 wake-one fix) | Connections spent on work that appends nothing | Investigate reads outside the transition's transaction and empty lease attempts after a wake-up; an in-memory matching service that hands tasks to polls without a DB round trip |
| One outbox relay at a time | Kafka publish throughput is one node's | A relay per hash range of `workflow_id`, each with its own advisory lock |
| Outbox rows are written even when no node runs a relay | The backlog grows without bound | Run a relay, or alert on `conductor_outbox_backlog` |
| Queue gauges come from a `GROUP BY` query on every node every 5s | Small fixed DB load per node, growing with nodes | Sample on the outbox-relay leader only, or keep counts in a table |
| Span start/end times come from each node's clock | Slight ordering skew between spans from different hosts in Jaeger (persistence still uses DB time) | NTP; it affects only the trace view |
| A workflow's trace can last days | Some backends drop or split very long traces | A new trace per workflow task, linked to the start span |
| Kubernetes Services balance per TCP connection, and a gRPC worker keeps one connection | Each worker sticks to one engine node: load spreads by worker, not by request (correct either way) | Client-side round-robin over a headless Service, or an L7 proxy (Envoy, a service mesh) |
| The chart ships no Kafka | The outbox relay is off in Kubernetes unless pointed at an external broker | Amazon MSK or a Kafka operator (Strimzi), then `engine.outbox.*` |
| The DB password is in Terraform state and the Helm release | Anyone who can read state or the release Secret can read it | RDS-managed master password in Secrets Manager, synced into the cluster with External Secrets; or IAM database authentication |

---

## 11. Milestones and acceptance criteria

Every milestone is built test-first, ends with `.\mvnw.cmd verify` (and `pytest` where relevant) green, is committed in small commits, and ends with `docs/learning/milestone-N.md`.

### M0: Scaffold
- [ ] Maven wrapper plus a multi-module parent POM (`conductor-core`, `conductor-proto`, `conductor-server`, `conductor-testkit`) with pinned versions (Java 21, Spring Boot 3.5.x).
- [ ] `docker-compose.yml` with Postgres 17 (healthcheck, named volume). `docker compose up -d` brings it up healthy.
- [ ] The Spring Boot app starts against compose Postgres, and `/actuator/health` returns `UP`.
- [ ] One smoke test per module. A Testcontainers test proves the app context starts against real Postgres.
- [ ] GitHub Actions: `mvn verify` on push/PR (ubuntu, Temurin 21, Maven cache). Testcontainers runs there.
- [ ] README skeleton, `.gitignore`, `.editorconfig`.

### M1: Workflow model, event-sourced persistence, REST API
- [ ] `conductor-core`: event records, `WorkflowState` reducer (fold events → state), validation of illegal transitions. Pure unit tests cover every event type and each illegal sequence.
- [ ] Flyway `V1` migration for `workflow_executions`, `workflow_events` and `tasks`.
- [ ] `EventStore`: append within a transaction, read history in order. Integration tests: contiguous seqs, a duplicate seq is rejected, a concurrent append to one workflow is serialized.
- [ ] REST: `POST /workflows` (idempotent on `workflowId`), `GET /workflows/{id}`, `GET /workflows/{id}/history`. MockMvc tests plus a full-stack Testcontainers test.
- [ ] Starting a workflow atomically creates the execution, the two initial events and a pending workflow task (verified by a test that forces a failure mid-transaction and asserts nothing persisted).

### M2: gRPC worker protocol
- [ ] The `.proto` contract compiles. gRPC server on virtual threads, gracefully shut down by Spring.
- [ ] Poll/complete/fail for workflow and activity tasks, with long polling and `SKIP LOCKED` dequeue.
- [ ] Leases with fencing tokens. A completion with a stale token is rejected (test).
- [ ] Heartbeats extend leases. The lease reaper expires dead leases.
- [ ] Retry with exponential backoff and jitter. The backoff calculator is unit-tested, and an integration test shows an activity that fails twice and succeeds on attempt 3 with the expected `visible_at` spacing.
- [ ] start-to-close, heartbeat and schedule-to-close timeouts each have a dedicated test.
- [ ] The Java testkit runs a 3-activity workflow end to end through gRPC.
- [ ] One-outstanding-workflow-task rule enforced (test: an activity completes while a workflow task is in flight → exactly one follow-up workflow task).

### M3: Crash recovery, replay, fault injection
- [ ] Replay with determinism checks in the testkit. A non-deterministic workflow yields `WorkflowTaskFailed` with a clear cause.
- [ ] Fault-injection harness: kill workers mid-activity, mid-workflow-task and between side effect and completion. Kill the engine process (SIGKILL / TerminateProcess, not a graceful shutdown) and restart it against the same DB.
- [ ] **Chaos test:** run ≥200 workflows while randomly killing workers and restarting engine nodes. Assert that every workflow reaches `COMPLETED`, has exactly one `WorkflowExecutionCompleted`, has contiguous history seqs, and that a history invariant checker passes on all histories.
- [ ] Activity side-effect counter demonstrates at-least-once execution and dedup via the idempotency key.
- [ ] Recovery time (engine restart → workflows progressing again) is measured and logged, an input for M9.

### M4: Sagas, durable timers, signals
- [ ] `StartTimer`/`CancelTimer` commands, `timers` table, timer firer. Test: a timer survives an engine restart and fires once.
- [ ] Signals REST endpoint plus `SignalReceived`. Tests cover a signal before the wait (buffered), a signal after the wait, and a signal to a closed workflow (409).
- [ ] Wait-for-signal with timeout: both race outcomes are deterministic on replay.
- [ ] Saga helper in the testkit. Test: step 3 fails → compensations 2 and 1 run in reverse order, each retried on failure.
- [ ] (Stretch, not built) workflow cancellation.

### M5: Python SDK and AI research-agent demo
- [ ] `sdk-python` package: decorators, deterministic replay driver, worker, client, `Saga`, `wait_for_signal`, `sleep`, heartbeats.
- [ ] pytest unit tests for the replay driver (no server). Integration tests against an engine started with Docker Compose.
- [ ] Cross-language conformance: the same workflow scenarios pass with the Java testkit and the Python SDK.
- [ ] Demo runs end to end with the mock LLM: start → draft → approve via `curl` → publish. Killing the Python worker mid-run and restarting it resumes the workflow correctly.
- [ ] CI runs the Python tests.

### M6: Horizontal scaling and the Kafka event stream
- [ ] Multi-node test: 3 engine nodes on one DB. Each task is leased by exactly one node (no double dispatch). Killing a node loses nothing.
- [ ] Background scanners are safe on N nodes (`SKIP LOCKED`). Test: a timer fires exactly once with 3 nodes.
- [ ] Transactional outbox plus relay → Kafka topic `conductor.workflow-events`, keyed by `workflow_id` for per-workflow ordering. Test: every committed event is published, and per-workflow order is preserved (consumers dedupe on `(workflow_id, seq)`, since delivery is at-least-once).
- [ ] Kafka (KRaft mode, no ZooKeeper) added to Docker Compose.
- [ ] (Optional) `LISTEN/NOTIFY` poll wakeups, with measured latency impact.

### M7: Observability
- [ ] Prometheus metrics from §8 exposed at `/actuator/prometheus`, verified by a test.
- [ ] OTel traces propagated across engine → worker (Java and Python) for one workflow, visible in Jaeger.
- [ ] Compose stack: Prometheus, Grafana (provisioned datasource and dashboard), OTel Collector, Jaeger.
- [ ] Structured JSON logs with workflow/trace IDs.

### M8: Deployment
- [ ] Dockerfiles for the engine and the Python demo worker. Images build in CI.
- [ ] Helm chart installs on kind. A smoke test runs the demo workflow in-cluster. `helm lint` passes in CI.
- [ ] Terraform for VPC, EKS and RDS passes `terraform fmt -check` and `terraform validate` in CI. **No `plan`/`apply` without explicit approval.**

### M9: Load test and polish
- [ ] Load generator measures **throughput** (workflows/s completed), **p50/p99 start-to-complete latency** for a 3-activity workflow, and **recovery time** after killing an engine node under load, at 1 and 3 engine nodes.
- [ ] Results recorded in `docs/benchmarks.md` with hardware, configuration and the raw numbers.
- [ ] Architecture diagram, polished README (quickstart, design overview, guarantees, limitations).
- [ ] Resume bullets in `docs/resume.md` that cite **only measured numbers** from `docs/benchmarks.md`.

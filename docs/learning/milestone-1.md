# Milestone 1: Workflow model, event-sourced persistence, REST API

## What was built

**`conductor-core` (pure Java, 34 tests, about 0.1s)**
- `HistoryEvent`: a **sealed interface** with 12 event records covering the workflow lifecycle, the workflow-task lifecycle and the activity lifecycle.
- `WorkflowState`: the **reducer**. It folds a history into current state and rejects illegal transitions: non-contiguous seqs, events after the workflow closed, a second open workflow task, command events outside a workflow-task completion, reused activity seqs, and completions of activities that aren't open.
- `Payload` (opaque JSON), `Failure`, `WorkflowStatus`.

**`conductor-server`**
- Flyway `V1__create_core_tables.sql`: `workflow_executions`, `workflow_events`, `tasks`, with constraints and partial indexes.
- `EventStore.transition(workflowId, decider)`: the single write path for workflow state.
- `WorkflowService.start` (idempotent, atomic), `get` and `history`.
- REST: `POST /api/v1/workflows`, `GET /api/v1/workflows/{id}`, `GET /api/v1/workflows/{id}/history`. Errors are RFC 9457 problem details, and validation errors list the rejected fields.

**Tests: 84 total, all green.** The integration tests run against real Postgres 17. Highlights:
- 40 concurrent transitions on one workflow produce a contiguous, valid history.
- 20 concurrent starts with the same ID create exactly one execution.
- A failure injected mid-start leaves zero rows in all three tables.
- The database rejects a duplicate event seq even when application checks are bypassed.

**Manually verified:** I ran the real jar against Docker Compose Postgres and exercised it with curl (201 with `Location`, then 200 on repeat, history, 400, 404). In `psql`, `attributes->'input'->>'topic'` returns the input field, so the stored JSON is queryable.

## Example
```powershell
curl.exe -X POST localhost:8080/api/v1/workflows -H "Content-Type: application/json" `
  -d '{"workflowId":"demo-1","workflowType":"ResearchWorkflow","taskQueue":"research","input":{"topic":"durable execution"}}'
curl.exe localhost:8080/api/v1/workflows/demo-1/history
```
```json
{"workflowId":"demo-1","events":[
  {"seq":1,"eventType":"WorkflowExecutionStarted","timestamp":"…","attributes":{"workflowType":"ResearchWorkflow","taskQueue":"research","input":{"topic":"durable execution"}}},
  {"seq":2,"eventType":"WorkflowTaskScheduled","timestamp":"…","attributes":{}}]}
```

## Design choices, and why

### 1. Event sourcing: the history *is* the state
`workflow_events` is append-only and is the source of truth. `workflow_executions` is a **projection**, a cached summary updated in the same transaction, which exists for fast reads (`GET /workflows/{id}` doesn't replay anything) and as the lock target.

Why event sourcing for a workflow engine specifically: the worker needs the *history* to replay workflow code (SPEC §3.1). We'd have to store it anyway, so making it the source of truth costs nothing extra, and it gives a complete audit trail of every step for free.

*Alternative:* store only current state (a `status` column plus a `current_step` column). That's simpler, but it can't support replay, can't answer "what happened?", and every bug silently overwrites the evidence.

### 2. Decide/evolve: one write path for everything
```
transition(id, decider):
    lock row  →  replay history into state  →  events = decider(state)
              →  apply each event to state (validates)  →  insert events + tasks + projection
```
`WorkflowState.apply` (the *evolve* function) is the only place that knows what's legal. The *decider* is a plain function `state → new events`. M2's "complete activity task", M4's "fire timer" and "deliver signal" will all be new deciders. **No feature gets its own write path**, so there's exactly one place to get the locking and atomicity right, and it's already tested.

This is a well-known functional event-sourcing pattern (decide: `(command, state) → events`; evolve: `(state, event) → state`).

### 3. Sealed interface plus exhaustive `switch`
`HistoryEvent` is `sealed ... permits` 12 records. `WorkflowState.apply` switches over it **without a `default` branch**, so adding a 13th event type is a *compile error* until the reducer handles it. The server's serialization registry is derived from `HistoryEvent.class.getPermittedSubclasses()`, so new events are automatically serializable, and `EventCodecTest.samplesCoverEveryEventType` fails if the round-trip test doesn't cover one.

### 4. Validate before mutating
Every branch of `apply` checks everything before writing any field, so a rejected event leaves the state untouched. There's a dedicated test for this. Combined with the transaction, an illegal event in a batch rolls back *all* events in that batch (also tested).

### 5. Pessimistic row lock (`SELECT … FOR UPDATE`) per workflow
The lock serializes transitions *for one workflow* while different workflows run fully in parallel.

**I verified the test actually depends on the lock (a manual mutation test).** I removed `FOR UPDATE` and re-ran `EventStoreIT`. The concurrency test failed with `duplicate key value violates unique constraint "workflow_events_pkey"`: two threads read the same `lastSeq` and both tried to write the same seq. Then I restored it. That one experiment shows two things:
- the test really exercises the lock (a test that passes no matter what is worthless);
- the `(workflow_id, seq)` primary key is a real second line of defense: without the lock you get a loud failure, never a forked history.

*Alternative: optimistic concurrency* (a `version` column, `UPDATE … WHERE version = ?`, retry on conflict). It's better when conflicts are rare and transactions are long, because nobody waits. Here transactions take milliseconds and per-workflow contention is low, so blocking briefly is simpler than writing retry loops around every transition.

### 6. Idempotent start via `INSERT … ON CONFLICT DO NOTHING`
A client that times out on `POST /workflows` doesn't know whether the workflow started. Supplying its own `workflowId` lets it retry safely: the second call returns `200` with the existing execution instead of creating a duplicate.

Why `ON CONFLICT` instead of "SELECT, then INSERT if missing": two concurrent requests could both see "missing" and both insert (a check-then-act race). With `ON CONFLICT`, the second insert *waits* on the first transaction's uncommitted row, then does nothing and returns 0 rows. The test fires 20 concurrent starts with one ID and asserts exactly one `created`.

Reusing an ID for a *different* workflow type or queue returns `409`. That's the same contract as Stripe-style idempotency keys: same key plus a different request is a client bug, not a retry.

### 7. Tasks are created in the same transaction as their events
`WorkflowTaskScheduled` → insert a `tasks` row; `ActivityTaskScheduled` → insert an activity task. The atomicity test makes the task insert fail and checks that nothing persisted. Without this, a crash between "event written" and "task enqueued" would leave a workflow `RUNNING` that no worker ever picks up: a **stuck workflow**, the classic dual-write bug.

### 8. Database time, not JVM time
`append` reads `SELECT now()` once and uses it for every event in the transition. In Postgres, `now()` is the *transaction start time*, so all events in one transition share a timestamp. With several engine nodes (M6), each JVM's clock differs slightly, but the database's clock is a single source of truth.

### 9. `Payload` as raw JSON text in core
Core can't depend on Jackson, so `Payload` is just a `String` holding JSON. A Jackson module in the server writes it as **embedded JSON** (`"input": {"topic": …}`), not an escaped string (`"input": "{\"topic\"…"`), so it's readable and queryable in `jsonb`. The serializer uses `writeRawValue`, which trusts that the text is valid JSON. That holds today, because every payload is parsed from a REST body or read from `jsonb`. M2's gRPC boundary must validate payloads before they reach it (noted in the code).

### 10. `Propagation.MANDATORY` on `append`
`append` assumes the caller holds the row lock inside a transaction. `MANDATORY` makes calling it without a transaction throw immediately (tested), instead of silently auto-committing each statement, which could persist half a transition.

### 11. Tests share one Postgres container
The atomicity test swaps in a Mockito spy, which forces a separate Spring context. With a container bean per context, that would start a second container. The container is now a static singleton (`@Bean(destroyMethod = "")` so closing one context doesn't stop it), and tests isolate their data with **unique workflow IDs** instead of truncating tables. That's also safe if tests ever run in parallel.

## Problems hit along the way (and what they teach)

**VS Code was rebuilding into `target/` during `mvnw verify`.** The integration tests failed with `NoClassDefFoundError: WorkflowState`, a class that obviously exists. Then the folder I was inspecting vanished mid-command. Cause: VS Code's Java extension (Eclipse JDT plus m2e) builds in the background into the same `target/` directory. Fix: a Maven profile activated by the `m2e.version` property, which only the IDE sets, that redirects IDE output to `target-ide/`. Lesson: when a "class not found" error makes no sense, suspect something else modifying the build output.

**An IDE extension moved the repo to a new branch.** A VS Code Java "app modernization / upgrade" extension auto-stashed my uncommitted SPEC/README edits and switched to a branch `appmod/java-upgrade-20261210005549`. Two of my commits landed there. Nothing was lost: I fast-forwarded `main`, popped the stash, and committed. The extension's branch is still there for you to delete. Lesson: `git reflog` is the flight recorder that shows exactly what happened to `HEAD` and when.

## Alternatives considered (summary)
| Decision | Chosen | Alternative | Why not (here) |
|---|---|---|---|
| State storage | Event log + projection | Mutable state row only | No replay, no audit trail |
| Concurrency | Pessimistic row lock | Optimistic `version` column | Retry loops everywhere; contention is low |
| Idempotent start | `ON CONFLICT DO NOTHING` | SELECT then INSERT | Check-then-act race |
| Event format in DB | `jsonb` + type name | Protobuf bytes | Not human-readable or queryable |
| Event type registry | Sealed `getPermittedSubclasses()` | Manual map / Jackson `@JsonSubTypes` | Easy to forget an entry; annotations would leak Jackson into core |
| Reducer style | Confined mutable state | Fully immutable state | O(n²) map copying on replay, for no safety gain |
| Data access | `JdbcClient` + SQL | JPA/Hibernate | The locking and ON CONFLICT semantics must be explicit |

## Known gaps (deliberately deferred)
- Replaying the full history on every transition is O(history length). Fine for now; the standard fix is a snapshot of state in the projection row (SPEC §10).
- Event type names are class names, so renaming an event class would orphan stored history. Once there's real data, renames need a migration or an alias in `EventCodec`.
- `needs_workflow_task` exists in the schema but is first used in M2.

## Interview questions

**1. Walk me through what happens, at the database level, when a client starts a workflow.**
One transaction does four things:
- `INSERT … ON CONFLICT DO NOTHING` the execution row. If it already existed, return it (200 OK), with no other writes.
- Read `now()` once.
- Validate `[WorkflowExecutionStarted, WorkflowTaskScheduled]` by applying them to an empty `WorkflowState`, then insert both with seqs 1 and 2.
- Insert a pending `WORKFLOW` task row, and update the projection (`next_event_seq = 3`, `workflow_task_open = true`).

Either all of that commits or none of it does. I have a test that injects a failure at the last insert and verifies nothing persisted. That matters because a workflow with events but no task would be stuck forever.

**2. Two requests try to modify the same workflow at the same moment. What happens?**
Every transition starts with `SELECT … FOR UPDATE` on that workflow's execution row, so the second transaction blocks until the first commits. It then replays history that includes the first transaction's events and decides based on fresh state. Different workflows don't contend at all. As a safety net, the `(workflow_id, seq)` primary key makes a duplicate seq physically impossible. I verified both layers by deleting the lock and watching my concurrency test fail with a primary-key violation.

**3. Why event sourcing? What are the downsides?**
A durable workflow engine needs the history anyway, because workers replay workflow code against it to recover. Making the log the source of truth also gives a full audit trail and makes debugging easy: you can see exactly which step did what, and when. The downsides:
- Reading state means replaying events (I mitigate that with a projection table, and later snapshots).
- The event schema is effectively a permanent API, since old events must stay readable forever.
- Queries over current state need projections that must be kept consistent. I update mine in the same transaction, so they can't drift.

**4. How do you make "start workflow" idempotent, and why not just check whether the ID exists first?**
The client can supply the workflow ID, and I insert with `ON CONFLICT (workflow_id) DO NOTHING`. If 0 rows are inserted, the workflow exists and I return it with 200 instead of 201. Check-then-insert has a race: two concurrent requests both see "not found" and both insert, or one fails on the unique constraint with a 500. With `ON CONFLICT`, Postgres handles the race: the second insert waits for the first transaction, then does nothing. My test fires 20 concurrent starts with one ID and asserts exactly one creation. Reusing an ID with a different workflow type returns 409, because that's a client bug, not a retry.

**5. Why model events as a sealed interface of records? What does it buy you over, say, an enum plus a JSON map?**
Type safety at three levels:
- Each record validates its own fields in its constructor, so an invalid event can't even be constructed.
- The reducer's `switch` over the sealed type is exhaustive, so if someone adds an event type and forgets to handle it, the code doesn't compile.
- The serializer derives its registry from the permitted subclasses, plus a test asserts every subclass round-trips, so it's impossible to add an event that can't be stored.

With an enum and a `Map<String, Object>`, each of those would be a runtime bug discovered in production, inside a history that has to stay readable forever.

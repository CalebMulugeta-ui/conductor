# Milestone 6: Several engine nodes and the Kafka event stream

## What was built

Through M5 every test ran one engine. The design always said nodes were stateless and coordinated only through Postgres, but nothing proved it. M6 proves it with three real engine JVMs, fixes the two places where several nodes worked correctly but badly, and adds the first outward-facing integration: every history event published to Kafka.

**Proving multi-node correctness**
- `chaos/MultiNodeIT`: three engine processes (separate JVMs, same database), two workers per node, 150 workflows of activity → 200 ms timer → two activities.
  - `noTaskIsDispatchedTwiceAcrossThreeNodes`: no faults, start-to-close 30 s, so any second run of an activity can only be a double dispatch. Every activity must run exactly once, every node must have dispatched work, and each timer fires exactly once while three nodes' timer firers race.
  - `killingANodeLosesNothing`: the victim node's activities are frozen right after their side effect, so work is provably in flight through it. Then the node is SIGKILLed and never restarted. The survivors must re-run exactly the frozen activities (attempt ≥ 2) and finish every workflow.
  - Both tests then check every history (contiguous seqs, one completion, replay matches) and consume the Kafka topic.
- `EngineClient` rotates across nodes and fails over to the next one when a node is dead.

**Background scanners split the work** (`EventStore.tryTransition`): the timer firer and lease reaper take the workflow lock with `SKIP LOCKED` and skip a workflow another node is already handling. Test: `ScannerSkipLockedIT`.

**Transactional outbox → Kafka** (package `dev.conductor.server.outbox`, SPEC §4.4)
- `V4__event_outbox.sql`: `event_outbox(id bigserial, workflow_id, seq)`, a pointer to the event row.
- `EventStore` inserts one outbox row per appended event, in the transition's transaction, always.
- `OutboxRelay` (a `BackgroundScanner`, on nodes with `conductor.outbox.enabled=true`): advisory try-lock → read the oldest rows → publish → wait for acks → delete, in one transaction.
- `KafkaEventPublisher`: `acks=all`, `enable.idempotence=true`, key = workflow id, topic `conductor.workflow-events`.
- `OutboxIT` (five tests), plus Kafka checks in `MultiNodeIT` against a real broker (`KafkaTestcontainer`, `apache/kafka:3.9.2`, KRaft).
- Docker Compose gains a Kafka service. The compose engine runs the relay.

**Cross-node wake-ups** (`TaskWakeupListener`, `conductor.poll.listen-notify`, on by default): a transition that creates a task also runs `pg_notify`; each node listens on one dedicated connection and wakes its local long-polls. Test: `CrossNodeWakeupIT`. Measured in `docs/benchmarks.md`.

## Design choices, and why

### 1. No cluster membership at all: Postgres is the only coordinator
There is no leader election, no gossip, and no node registry. Every piece of shared state (tasks, leases, timers, the outbox) is a row, and every claim on it is a row lock or a fencing token. Adding a node means starting a process. Losing one means its leases expire and someone else's reaper takes over.
- **Alternatives:** a leader that assigns work (needs ZooKeeper/etcd or Raft, and the leader becomes the bottleneck and a failover problem); Temporal-style sharding of workflows onto nodes (much higher throughput, but needs a membership protocol and shard handoff).
- **Cost:** Postgres is the throughput ceiling and the single point of failure (SPEC §10). At this project's scale that's the right trade.

### 2. Why `FOR UPDATE SKIP LOCKED` for the dequeue (built in M2, proven in M6)
The dequeue selects the oldest pending task with `FOR UPDATE SKIP LOCKED` and leases it in the same transaction.
- With **no lock**, two nodes read the same pending row and both lease it. The mutation check shows this: activities ran up to 9 times.
- A **plain `FOR UPDATE`** would also be correct (in READ COMMITTED, the waiting transaction re-checks the row after the lock is released, sees it is no longer `PENDING`, and moves on). But every poller then queues behind the first one, so dispatch is serialized.
- `SKIP LOCKED` lets each poller take a *different* row immediately. That's what makes Postgres usable as a queue.
- **Alternative:** optimistic claiming, `UPDATE … WHERE status='PENDING' RETURNING`. It works, but under contention many pollers race for the same oldest row and most lose.

### 3. Scanners: try-lock, not wait-lock
The timer firer and lease reaper were already *correct* on N nodes: each re-checks its item under the workflow lock, so a duplicate does nothing. But all nodes walked the same due-list in lockstep. Each queued on the others' locks, then replayed a history only to find the work already done. `tryTransition` takes the workflow lock with `SKIP LOCKED` and returns empty if it's busy; the next pass (a second later) picks it up if it's still due.
- **Why lock the workflow row and not the timer row:** every transition locks the workflow row first. A scanner that locked a timer row and *then* the workflow row would take locks in the opposite order from a transition, a textbook deadlock.
- **Cost:** under heavy contention an item can be skipped for a pass. Timers can fire up to one scan interval late; they already could.

### 4. The transactional outbox
**The problem (dual write):** a transition must update Postgres and publish to Kafka, and no transaction spans both. Publish after commit and a crash in between loses the event. Publish before commit and a rollback announces something that never happened.

**The fix:** write the intent to publish as a row *in the same transaction* as the event. Commit means it will be published; rollback means it never existed. A relay publishes afterwards. This is the standard pattern; Debezium-style change data capture is the main alternative (see the table below).

Four sub-decisions:
- **Delete published rows; don't track "highest id published".** Sequence values are handed out at insert time, but transactions commit in any order. Transaction T1 takes id 10, T2 takes id 11, T2 commits, the relay publishes 11 and records "done up to 11", T1 commits. A cursor never looks at 10 again, so the event is lost silently. With deletion, "unpublished" just means "still in the table". `OutboxIT.rowsThatCommitAfterLaterRowsWerePublishedAreStillPublished` builds exactly this interleaving with latches and fails against a cursor.
- **One relay at a time, via `pg_try_advisory_xact_lock`.** Two relays would publish different batches concurrently, and a workflow's event 6 could reach Kafka before event 5. The advisory lock is *transaction-scoped*: it's released on commit, on rollback, and when the connection dies, so a crashed relay never strands the lock, and there's no leader election to build. A *session-scoped* advisory lock would be dangerous with a connection pool, because the lock stays on a pooled connection that's handed to someone else.
- **Per-workflow order, end to end.** Upstream: transitions on one workflow are serialized by its row lock, so event n+1's outbox row is inserted only after event n committed, and ids follow seq within a workflow. The relay reads in id order. Kafka: key = workflow id, so one workflow → one partition, and Kafka preserves order within a partition. The idempotent producer keeps its own retries from duplicating or reordering within a partition.
- **Pointer rows, not payload copies.** The event row is written in the same transaction anyway; copying its JSON would double the write on the hot path. The relay pays a primary-key join instead.

**Delivery is at-least-once.** If the broker acks part of a batch and the transaction then fails, the whole batch is sent again. Exactly-once delivery to an outside consumer isn't achievable without the consumer's cooperation, so consumers deduplicate on `(workflowId, seq)`, which is a natural idempotency key.

**Cost:** the relay holds a database transaction open while it waits for Kafka acks (bounded by `delivery.timeout.ms` = 30 s). And one relay caps publish throughput at one node's (fix in SPEC §10: a relay per hash range of `workflow_id`, each with its own advisory lock).

### 5. The outbox write must not depend on the node's configuration
The first version had one flag for both the outbox *write* and the *relay*. That is wrong in a cluster. During the rolling deploy that turns the outbox on, old pods keep committing events without outbox rows, and those events are never published, silently. The full test suite found it (bugs section). Now every node always writes; the flag only decides who relays. The new cost: if no node ever runs a relay, the table grows. M7 will expose the backlog as a metric to alert on.

**The lesson:** in a cluster, a per-node setting that changes *what gets written to shared state* is a correctness hazard, because during a deploy different nodes have different settings. Settings that only change *what a node does* (run a relay or not) are safe.

### 6. LISTEN/NOTIFY for cross-node wake-ups
Before M6, a long-poll was woken by an in-memory signal when work committed *on the same node*. Work committed on node A reached a worker waiting on node B only at B's next 1 s re-check (benchmark: p50 989.9 ms).
- `pg_notify` runs inside the transaction and Postgres delivers it **only on commit**: the same guarantee as the in-memory after-commit hook, with no woken poller finding nothing because the transaction hasn't committed yet.
- `LISTEN` is session state, so it needs **one dedicated connection** held outside the Hikari pool (a pooled connection would be handed back and reused).
- Notifications are lost while the listener is disconnected, so on every (re)connect the node wakes **all** its polls once, and the periodic re-check stays as the backstop. LISTEN/NOTIFY is a latency optimization; correctness never depends on it.
- **Cost:** Postgres takes a database-wide lock briefly at commit for transactions that ran `NOTIFY`, which serializes those commits. Not measured yet (M9). It can be turned off with `conductor.poll.listen-notify=false`.
- **Alternatives:** Redis pub/sub or Kafka for wake-ups (another moving part to keep consistent with the DB); a matching service that holds polls in memory (Temporal: the scalable answer, much more code).

### 7. Testing with real processes and a real broker
- **Separate JVMs, not threads.** Three Spring contexts in one JVM would share static state and couldn't be SIGKILLed independently. `EngineProcess` (from M4) gives each node its own process.
- **Making "double dispatch" observable.** A 30 s start-to-close timeout in a fault-free run means no legitimate retry can happen within the test, so *any* repeat is a double dispatch. The test fails as soon as a key runs twice instead of waiting for a timeout.
- **Making "work in flight" provable.** `Hold` freezes the victim node's activities after their side effect, so at the moment of the kill we *know* which tasks were leased through it. The assertion is precise: exactly those keys re-ran on survivors, with attempt ≥ 2.
- **Kafka verified by consuming the topic.** Not by mocking the producer: the test reads every partition from the beginning and compares, per workflow, the deduplicated arrivals with the history.

## Bugs and surprises caught along the way
- **Rolling-deploy hazard (real design bug).** The first full `verify` failed: both `MultiNodeIT` tests timed out waiting for Kafka events. The cause was Spring test contexts cached from earlier ITs, with the outbox off and their scanners still running against the shared database. They fired timers for MultiNodeIT's workflows and wrote `TimerFired` events with no outbox row. That is exactly what an old pod would do in production. Fixed by design choice 5.
- **A test racing the system's own scanners.** `ScannerSkipLockedIT` first took the workflow lock after the timer came due, and occasionally the context's own background scanner got there first. Fixed by taking the lock *before* the item is due.
- **Parallel node boot swallowed failures.** `startNodes` fired boots on virtual threads and didn't look at the results; a node that failed to start showed up later as a confusing timeout. Now `CompletableFuture.join` rethrows.
- **A mutation that failed slowly.** The first double-dispatch mutation made the test time out after 3 minutes instead of failing clearly. Now the wait ends as soon as any key runs twice.
- **Null-safety in an assertion.** The random-key mutation produced keyless records and an NPE in the key check; the assertions were reordered and made null-safe so the *intended* assertion reports the failure.
- **The test topic is shared.** Other tests' outbox backlog lands on Kafka too, so `MultiNodeIT` counts only its own workflow ids and, on failure, reports the outbox backlog and what arrived.
- **A test that never used its own database (found by the first CI run).** `GrpcServerShutdownIT` (from M2) passed its Testcontainers URL through `SpringApplicationBuilder.properties(...)`. Those are Spring's *default* properties, the lowest precedence, so `application.yml`'s `localhost:5433` won, and locally the test quietly ran against the compose Postgres. On GitHub's runner nothing listens on 5433, so it failed. The fix passes them as command-line arguments (which outrank `application.yml`). It's verified by pointing the yml default at a dead port: the test failed before the fix and passes after it. Lesson: a test environment that always has the dev database running can hide a test's dependency on it. CI's clean machine is part of the test.
- **Tooling:** VS Code's Java language server compiles into the same `target/` folders as Maven and leaves broken stub classes ("Unresolved compilation problems"), which explains the flake seen in M5. Workaround: run Maven in a mirror of the repo. In that mirror, `tar` preserved old modification times, so Maven kept a mutated class after its source was restored (fixed with `tar -m`). In PowerShell, `bash` resolved to WSL rather than Git Bash, so one mutation loop never synced and mutations piled up; they were redone one at a time. The Kafka container once exited with code 126 during startup; it passed on retry and hasn't recurred. It's noted as one to watch.

## Mutation checks (remove the mechanism, the test must fail)
| Mechanism removed | Test | Result |
|---|---|---|
| `FOR UPDATE SKIP LOCKED` on the dequeue | `MultiNodeIT.noTaskIsDispatchedTwice…` | fails: activities ran up to 9 times |
| Lease reaper disabled | `MultiNodeIT.killingANodeLosesNothing` | fails: workflows stranded |
| Scanners use the blocking lock again | `ScannerSkipLockedIT` (both tests) | fails (this was the test-first failure) |
| Relay ignores the advisory lock | `OutboxIT.aRelayDoesNothingWhileAnotherNodeIsRelaying` | fails |
| Outbox row written in its own transaction (`REQUIRES_NEW`) | `OutboxIT.aRolledBackTransitionLeavesNoOutboxRow` | fails (only that test) |
| "Highest id sent" cursor instead of deleting | `OutboxIT.rowsThatCommitAfterLaterRowsWerePublished…` | fails |
| Publish errors swallowed | `OutboxIT.aFailedPublishKeepsTheRows…` | fails (only that test) |
| Random Kafka record key | `MultiNodeIT` Kafka assertion | fails: seq order broken across partitions |
| No LISTEN/NOTIFY | `CrossNodeWakeupIT` | fails (test-first: 10 s timeout) |

## Alternatives considered (summary)
| Decision | Chosen | Alternatives | Why not (here) |
|---|---|---|---|
| Node coordination | Postgres row locks + leases | leader election (etcd/ZooKeeper), shard ownership | more infrastructure and failure modes; unneeded at this scale |
| Dequeue | `FOR UPDATE SKIP LOCKED` | plain `FOR UPDATE`, optimistic `UPDATE … RETURNING`, Redis/SQS queue | serialized pollers; contention retries; a second store to keep consistent with the DB |
| Publishing events | transactional outbox + relay | publish from the request thread; Debezium CDC from the WAL | dual-write loss; Kafka Connect and replication slots to operate |
| Tracking published rows | delete on ack | cursor (highest id) | skips rows that commit out of id order |
| Single relay | transaction-scoped advisory lock | leader election, session advisory lock, `SKIP LOCKED` on outbox rows | infrastructure; lock leaks on pooled connections; concurrent relays break per-workflow order |
| Cross-node wake-up | `LISTEN/NOTIFY` + re-check backstop | Redis pub/sub, matching service, shorter re-check | extra system; lots of code; more idle DB load |

## Known gaps (deliberately deferred)
- One relay at a time caps publish throughput; partitioned relays are the documented fix.
- The cost of `NOTIFY`'s commit lock under load is unmeasured (M9).
- Compose Kafka is a single broker with replication factor 1: `acks=all` means "the one replica", not durability against broker loss. Production would use 3 brokers, `min.insync.replicas=2`.
- Compose runs one engine. Multi-node runs exist only in the tests until Helm (M8) adds replicas behind a Service.
- No outbox backlog metric yet (M7).
- The latency numbers come from one dev machine (`docs/benchmarks.md`), with workers and engines on the same host.

## Measured (docs/benchmarks.md)
Dispatch latency, start → worker receives the task:
- same node: p50 5.3 ms
- cross-node, re-check only: p50 989.9 ms
- cross-node, LISTEN/NOTIFY: p50 12.5 ms, p99 23.5 ms

## Interview questions

**1. Two engine nodes poll the same queue. How do you guarantee a task is dispatched once?**
The dequeue is `SELECT … FOR UPDATE SKIP LOCKED LIMIT 1` followed by the lease update, in one transaction. Only one transaction can hold the row lock, and `SKIP LOCKED` sends the others to the next row instead of making them wait. Dispatch alone isn't enough, though: a node can pause (GC, network) past its lease and the task gets re-leased. So every lease carries a fencing token, and a completion with a stale token is rejected. The test runs three nodes with a timeout long enough that no legitimate retry happens and asserts every activity ran exactly once. Removing the lock clause made activities run up to 9 times.

**2. Why not just publish to Kafka after the database commit?**
Because the process can die between the commit and the publish, and the event is lost forever with no record that it was missed. Publishing before the commit is worse: a rollback means you announced something that never happened. The outbox makes "publish this" part of the same atomic commit as the event itself, and a relay delivers it later. The cost is at-least-once delivery, so consumers deduplicate on `(workflowId, seq)`.

**3. Your relay deletes rows after publishing. Why not keep a cursor of the highest id published? It's cheaper.**
Ids are assigned when a row is inserted, but transactions commit in any order. If the transaction holding id 10 commits after id 11 was published, a cursor at 11 never sees 10, and the event is lost silently. I have a test that builds that exact interleaving, and it fails against a cursor implementation. Deleting makes "unpublished" equal to "present in the table", which is true regardless of commit order. (A cursor can work if you only advance past ids older than every in-flight transaction, which is roughly what CDC tools do with the WAL position.)

**4. How do you keep one workflow's events in order on Kafka with several engine nodes?**
Three links. First, the workflow row lock serializes its transitions, so event n+1's outbox row is inserted only after event n committed. Second, only one relay runs at a time (a transaction-scoped advisory lock) and it publishes in id order, so a later batch can't overtake an earlier one. Third, the record key is the workflow id, so the workflow lives in one partition, which Kafka orders; the idempotent producer keeps retries from reordering. Remove any link and order can break. The random-key mutation demonstrated the third.

**5. You found a bug where a configuration flag lost events. What was it, and what's the general lesson?**
One flag controlled both writing outbox rows and running the relay. Any node with the flag off committed events without outbox rows, so they were never published. In production that's every old pod during the rolling deploy that turns the feature on. The test suite caught it because cached test contexts with the flag off shared the database with the multi-node test. The fix: the write is unconditional and the flag only chooses which nodes relay. The lesson: in a cluster, different nodes run different configurations during every deploy. So per-node settings must never change what gets written to shared state, only what a node itself does.

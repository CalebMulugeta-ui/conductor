# Milestone 7: Observability

## What was built

Through M6 the only way to see what the engine was doing was to read history rows in `psql`. M7 adds the three standard signals: metrics (how much and how fast), traces (what happened to one workflow, across processes), and logs that point to both. All of it can be seen in a local Grafana/Jaeger stack.

**Metrics** (package `dev.conductor.server.observability`, SPEC §8.1)
- `ConductorMetrics` defines these:
  - Counters: workflows started and closed (by outcome), activity attempts (by outcome), lease expirations.
  - Histograms: schedule-to-start latency, and transition duration.
- `QueueMetricsSampler` (a `BackgroundScanner`, every 5 s) queries three gauges: ready tasks per queue, age of the oldest ready task, and outbox backlog.
- `V5__task_leased_at.sql` records when a task was leased, so schedule-to-start is `leased_at − visible_at`. Both values come from DB time.
- Exposed at `/actuator/prometheus`. Test: `MetricsIT` (4 tests).

**Traces** (SPEC §8.2)
- `WorkflowExecutionStarted` gains `traceContext` (a W3C `traceparent` map). Old events without it still decode.
- `V6__task_trace_context.sql` copies the context onto every task row. The proto adds `map<string,string> trace_context` to both poll responses.
- `WorkflowTracing` creates two kinds of span:
  - the start span, a child of the caller's HTTP span;
  - one span per transition that appends events, parented to the stored context and linked to the request that triggered it.
- Workers start their spans as children of the context from the poll:
  - Java: `TestWorker.withOpenTelemetry`.
  - Python: `conductor._tracing`, plus the `tracer_provider` worker argument. The Python client also sends the caller's context when it starts a workflow.
- Tests:
  - `TracingIT`: a retried activity; every span belongs to one trace and is parented correctly.
  - Python: `test_tracing.py` (unit) and `test_trace_propagation.py` (against the engine).

**Logs** (SPEC §8.3)
- `LogContext` puts `workflow_id`, `task_id` and `traceId` in the MDC and restores the previous values afterwards.
- During a transition, `traceId` is the workflow's stored trace id.
- A new INFO line is logged when a lease expires.
- Test: `LogCorrelationIT`.

**Compose stack** (`deploy/observability/`, `--profile observability`)
- OTel Collector → Jaeger for traces.
- Prometheus scraping the engine.
- Grafana with both datasources and a 13-panel Conductor dashboard, provisioned from files.
- The compose engine logs Spring Boot structured JSON (logstash format).
- The research-agent demo worker exports its spans when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.

**Smoke test (done by hand on the compose stack).** I ran the demo through the full stack:
- Started a workflow with a `traceparent` header, approved it, and fetched that trace id from Jaeger's API.
- The trace held 24 spans from two services (`conductor-server`, `research-agent-worker`): the HTTP request, `start ResearchAgent`, every engine transition, 5 workflow-task spans and 3 activity spans.
- All 13 dashboard queries ran against Prometheus without errors.
- I killed the worker mid-draft. The lease-expiry log line came out as JSON with `workflow_id`, `task_id` and the caller's `traceId`.

## Design choices, and why

### 1. Count after commit, never inside the transaction
A transition can roll back after its decider ran: a lock timeout, a unique violation, a fencing failure. If the counter were incremented inline, Prometheus would report a workflow as "completed" when history says it isn't. Every counter, and the schedule-to-start timer, runs in `TransactionSynchronization.afterCommit`.
- **Alternative:** derive metrics from history (count events). That is always consistent, but it costs a query, or the Kafka stream plus a consumer, for something the engine already knows at commit.
- **Cost:** a crash between commit and the hook loses one increment. Metrics are allowed to be slightly lossy. History is not.

### 2. Bounded labels only
Labels are workflow type, activity type, task queue, kind and outcome. Workflow ids and task ids are never labels. Every distinct combination of label values is its own time series in Prometheus, so an id label grows the series count with traffic and eventually takes Prometheus down (a "cardinality explosion"). Per-workflow detail belongs in traces and logs, which are indexed by id.

### 3. Per-node counters, cluster-wide gauges, and how to aggregate each
- **Counters and histograms count what happened on this node.** Prometheus `sum`s them across nodes.
- **Histograms, not client-side percentiles.** Micrometer can compute a p99 inside the JVM, but you can't combine two nodes' p99s (the average of p99s is not a p99). Publishing buckets lets `histogram_quantile(0.99, sum by (le) (rate(..._bucket[1m])))` compute a true cluster-wide p99.
- **Queue gauges are queried from the shared database.** Every node reports the same number, so the dashboard uses `max`. `sum` would multiply the queue depth by the node count. A drained queue's series is removed (`MultiGauge` with overwrite), so it doesn't report a stale value forever.
- **Alternative for gauges:** keep counts in memory, incremented on enqueue and decremented on lease. Each node only sees its own share and drifts after crashes. The database is the truth, so I sample the database.

### 4. Schedule-to-start, not "poll latency"
The original §8 plan listed poll latency. What a user cares about is "how long did ready work wait for a worker". That is `leased_at − visible_at`, and it includes retry backoff correctly, because `visible_at` is when the task became *ready*, not when it was created. Both timestamps are DB time, so there is no clock skew between nodes. This metric and "age of oldest ready task" are the two scaling signals: when they climb, add workers.

### 5. One trace per workflow, stored in history
A workflow can run for days, survive engine restarts and move between nodes. In-memory context propagation (thread-locals) can't follow it. So the start's trace context becomes part of the start event, durable like everything else. It is copied onto each task row so the poll query doesn't need to read history.
- **Alternative:** a new trace per workflow task, linked to the start. It handles backends that dislike very long traces (listed in SPEC §10), but you lose the single "show me this workflow" view.
- **Why a map:** the W3C `traceparent`/`tracestate` today, and any other propagator later, with no schema change.

### 6. Flat spans, plus links to the triggering request
Every engine and worker span is a direct child of the start span. Each transition span carries a *link* to the span of the request that caused it, such as a worker's poll or a signal's HTTP call.
- **Parent vs link:** the parent says which workflow the span belongs to. The link says what caused this step. A signal's HTTP request belongs to the caller's trace, not the workflow's. A link connects the two without merging them.
- **Why not nest each step under the previous one?** A 50-step workflow becomes a 50-deep staircase in Jaeger, and the nesting adds no causal information.
- **Span naming:** a transition span is named after its closing event (`WorkflowExecutionCompleted`) if there is one, else its first event. All events are listed in `conductor.events`.

### 7. Sampling decided once, at start
The sampled flag is stored in the trace context, and every later span follows it. A workflow is either fully traced or not at all; half a trace is worse than none. The default is 100% because this is a demo. `CONDUCTOR_TRACE_SAMPLING` lowers it. Spans are always created (log correlation needs the ids) but are exported only if an OTLP endpoint is configured.

### 8. The Collector between apps and Jaeger
Apps send OTLP to the Collector, and only the Collector knows Jaeger. Changing to Tempo or a vendor is a config change in one file. The Collector also batches spans and has a memory limiter, so a burst gets dropped instead of crashing it. Metrics skip the Collector: Prometheus pulls from each node, and pulling gives it the `up` signal for free (a node that stops answering shows up as down).

### 9. Logs point to traces
A log line from a transition has `traceId` set to the **workflow's** trace id, read from the stored context, not the id of whichever request thread happened to run the code. You can then paste a log line's `traceId` into Jaeger and see the workflow. `LogContext` restores the previous MDC values, because scanner threads and pooled request threads are reused, and a leaked `workflow_id` would put wrong ids on unrelated log lines.

## Bugs and surprises caught along the way
- **`@SpringBootTest` turns observability off.** `/actuator/prometheus` returned 404 in the test. Spring Boot disables metrics export and tracing in tests unless the class has `@AutoConfigureObservability`. That annotation also gives the class its own Spring context.
- **Other "engine nodes" inside the test JVM.** `anExpiredLeaseIsCountedPerQueue` was flaky. Spring caches contexts from earlier test classes, and their lease reapers kept running against the shared database. Sometimes another context's reaper expired the lease, and the count went to *that* context's registry. This is the same multi-node effect M6 found (a cached context is effectively another node). Fix: each observability IT uses its own database (`PostgresTestcontainer.jdbcUrlForDatabase`).
- **Logback is configured once per JVM.** A test that checked for JSON log output passed or failed depending on which Spring context started first, because the first one configures Logback. Fix: the test asserts on the MDC captured by a `ListAppender` (what I actually built). The JSON format was checked in the compose smoke test.
- **Prometheus double-scraped the engine (found in the smoke test).** The config listed `engine:8080` and `host.docker.internal:8080`, the second meant for an engine run with `spring-boot:run`. But the compose engine publishes port 8080, so both targets were the same process. Both showed "up", and every `sum()` would have been doubled. Now only one target is listed, with a comment explaining why.
- **Postgres ran out of connections on CI (found after the first push).** `MultiNodeIT` and `CrossNodeWakeupIT` failed with `FATAL: sorry, too many clients already`. Spring caches every test context until the JVM exits, and each keeps a Hikari pool of 10 connections plus one `LISTEN` connection. Postgres allows 100. The three new observability ITs each have their own context (own database, observability on), adding ~33 held connections. On CI's class order they ran before the multi-node tests, whose three engine JVMs then couldn't connect. Locally the order was different, so it passed. I reproduced it locally with `-Dfailsafe.runOrder=reversealphabetical`. The fix is `@DirtiesContext` on those three classes: no other test can reuse their contexts, so they are closed after the class. The same order then passes. Lesson: a test suite has resource budgets too (connections, threads, ports), and class order can decide whether you exceed them.
- **Duplicate pytest file names.** `tests/unit/test_tracing.py` and `tests/integration/test_tracing.py` broke collection ("import file mismatch"), because the test folders aren't packages. Renamed the second to `test_trace_propagation.py`.
- **Collector 0.166 deprecated the `otlp` exporter alias.** Renamed it to `otlp_grpc/jaeger`; the warning is gone.

## Mutation checks (remove the mechanism, the test must fail)
| Mechanism removed | Test | Result |
|---|---|---|
| Counters incremented inline instead of after commit | `MetricsIT.aRolledBackTransactionCountsNothing` | fails (only that test) |
| Engine doesn't put the trace context in the poll response | `TracingIT` | fails: worker spans in their own traces |
| Start span not injected into the stored context | `TracingIT` | fails: no common trace |
| Python `task_span` ignores the received context | Python unit and integration tracing tests | fail |
| `LogContext` doesn't set `traceId` | `LogCorrelationIT` | fails |

## Alternatives considered (summary)
| Decision | Chosen | Alternatives | Why not (here) |
|---|---|---|---|
| When to count | after commit | inline, derive from history | phantom counts on rollback; an extra query or consumer |
| Percentiles | histogram buckets | client-side percentiles | can't be aggregated across nodes |
| Queue gauges | sampled from the DB | in-memory counters | per-node, drift after crashes |
| Trace scope | one trace per workflow, stored in history | a trace per task, linked | loses the single workflow view |
| Span shape | flat + links | nested chain | unreadable for long workflows, no extra information |
| Trace export | OTLP → Collector → Jaeger | apps export straight to Jaeger | backend choice baked into every service |
| Metrics transport | Prometheus pull | push (OTLP metrics, Pushgateway) | loses `up`; pull is the Prometheus norm |
| Log/trace link | MDC `traceId` = workflow's trace | the request thread's own trace | a log line couldn't be traced back to its workflow |

## Known gaps (deliberately deferred)
- Every node runs the queue-gauge query every 5 s. That is cheap with the partial index, but it grows with node count (SPEC §10).
- A span's timestamps come from the clock of the node that recorded it, so spans from different hosts may be slightly out of order in Jaeger. Persistence still uses DB time.
- There are no alerting rules yet, only a dashboard. Obvious first alerts: oldest ready task age, lease expiration rate, outbox backlog.
- The JSON log format is checked only by hand in compose, not by an automated test (because of the Logback once-per-JVM issue above).
- Compose runs one engine node, so the dashboard's multi-node aggregations (`sum` vs `max`) were reasoned about and unit-checked, not observed with real replicas. M8's Helm replicas will exercise them.
- No performance numbers in M7. The dashboard shows latencies, but nothing goes in `docs/benchmarks.md` until M9 measures it properly.

## Interview questions

**1. Why do you increment metrics after the transaction commits instead of where the event happens?**
Because the transaction can still roll back after the code that "saw" the event ran: a fencing failure, a constraint violation, a lock timeout. An inline counter would then report a workflow as completed when history says it never was, and the dashboard would disagree with the source of truth. I register a `TransactionSynchronization` and increment in `afterCommit`. The trade-off is that a crash between commit and the hook loses one increment. Lossy metrics are fine; wrong metrics aren't. I verified it by moving the increment inline: only the rollback test failed.

**2. You run three engine nodes. How do you show the p99 schedule-to-start latency for the cluster?**
Each node publishes histogram buckets, not a precomputed percentile. Prometheus sums the bucket rates across nodes and computes `histogram_quantile(0.99, sum by (le) (rate(conductor_tasks_schedule_to_start_seconds_bucket[1m])))`. You can't average three nodes' p99s: if one node handled 90% of the traffic, its tail dominates, and averaging hides it. The accuracy depends on bucket boundaries, which is why the histogram has an explicit maximum that fits the expected range.

**3. A workflow waits three days for a human approval and the engine restarts twice. How is it still one trace?**
The trace context is data, not thread state. At start, the engine injects the current span's context into a W3C `traceparent` and stores it in the `WorkflowExecutionStarted` event. It's also copied onto each task row and sent to workers in the poll response. Any node, at any time, can start a span with that stored context as its parent. Each step's span also links to the request that triggered it (a poll, a signal), since that request belongs to someone else's trace. The trade-off: a three-day trace is unusual, and some backends drop long traces. The alternative is a new trace per step, linked to the start.

**4. Your queue-depth gauge is reported by every node. Why is that correct, and how should it be aggregated?**
The value comes from a query on the shared database (`count(*)` of ready tasks per queue), so every node reports the same true number. In-memory counting would only see each node's share and drift after a crash. Because the values are identical, the dashboard aggregates with `max`; `sum` would multiply the depth by the number of nodes. It costs one small indexed query per node every 5 seconds. If that mattered, only the outbox-relay lock holder would sample.

**5. Name a bug the observability work itself caught.**
In the compose smoke test, Prometheus showed two healthy targets for one engine. I had listed both `engine:8080` (inside the compose network) and `host.docker.internal:8080` (for an engine run on the laptop). But the compose engine publishes port 8080, so the second address reached the same process through the host. Every counter would have been counted twice in any `sum`. Nothing errors; the dashboard just shows double throughput. I fixed it by scraping one target and documenting why. The lesson: "up" only tells you a target answers, not that it's a *different* target. Another one was in tests: cached Spring contexts' lease reapers expired leases and counted them in their own registries, which is the same "hidden extra node" effect as M6.

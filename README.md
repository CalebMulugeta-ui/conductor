# Conductor

**A durable workflow engine for AI agents.** Long-running, multi-step workflows (LLM calls, human approvals, external APIs) survive worker and server crashes. Every step's outcome is persisted to an event log, and execution resumes from the last checkpoint without re-running completed steps.

Built as a small [Temporal](https://temporal.io/): Java 21 engine nodes that coordinate only through PostgreSQL, gRPC workers (Java and Python), a REST API for clients.

**Benchmarks:** see [Performance](#performance).

## Features
- Event-sourced workflow state in PostgreSQL: every state transition is one transaction, appended exactly once
- gRPC worker protocol with task leases, fenced completions, heartbeats, retries with exponential backoff and jitter, and timeouts
- Crash recovery by deterministic replay, verified by a fault-injection suite that kills workers and engine processes mid-flight
- Sagas with compensation, durable timers, idempotent signals (e.g. human approvals)
- Python SDK with `@workflow` / `@activity` decorators, and an AI research-agent demo
- Stateless engine nodes that scale horizontally; cross-node wake-ups via `LISTEN/NOTIFY`; Kafka event stream via a transactional outbox
- OpenTelemetry traces (one trace per workflow, across days and restarts), Prometheus metrics, Grafana dashboard
- Docker images, a Helm chart tested on kind, Terraform for AWS (EKS + RDS)

## Architecture

```mermaid
flowchart LR
    client["Client<br/>(curl, app, SDK client)"]
    subgraph workers["Workers (your code)"]
        pyw["Python SDK worker<br/>workflow code (replayed)<br/>activities (side effects)"]
        jw["Java testkit worker"]
    end
    subgraph engine["Engine nodes ×N (Spring Boot, stateless)"]
        api["REST API"]
        grpc["gRPC WorkerService<br/>long-poll, leases"]
        core["conductor-core<br/>pure reducer, command validation,<br/>retry policy"]
        scan["Scanners<br/>lease reaper, timer firer,<br/>outbox relay (one leader)"]
    end
    pg[("PostgreSQL<br/>history events, executions,<br/>task queue, timers, outbox")]
    kafka[["Kafka<br/>conductor.workflow-events"]]
    obs["OTel → Jaeger<br/>Prometheus → Grafana"]

    client -- "start, signal, query" --> api
    pyw <-- "poll / complete / heartbeat" --> grpc
    jw <-- "poll / complete / heartbeat" --> grpc
    api --> core
    grpc --> core
    core -- "one transaction per transition<br/>(SELECT … FOR UPDATE)" --> pg
    scan -- "SKIP LOCKED" --> pg
    pg -. "LISTEN/NOTIFY wakes polls on every node" .-> grpc
    scan -- "publish committed events" --> kafka
    engine -.-> obs
```

**How a workflow runs.** Workflow code is ordinary code that runs on the *worker*, not the engine. The engine stores what happened (the history) and hands out tasks.
1. `POST /api/v1/workflows` appends `WorkflowExecutionStarted` and creates a workflow task, in one transaction.
2. A worker long-polls for it, replays the workflow code against the history, and returns commands ("schedule activity `draft_report`").
3. The engine validates the commands, appends the resulting events and creates an activity task, again in one transaction that first locks the workflow row.
4. An activity worker leases the task, runs the side effect, and completes it with its lease token. The engine appends the result and schedules the next workflow task.
5. Replay now sees the result in history and the code moves on. A crash anywhere means a task's lease expires and another worker replays from history: finished steps are never re-run.

**Design choices** (each is argued, with alternatives, in [SPEC.md](SPEC.md) and the [learning notes](docs/learning)):
- **The queue lives in Postgres**, so a task is created in the same transaction as the event that causes it: no dual write. Pollers dequeue with `FOR UPDATE SKIP LOCKED`.
- **Fenced leases.** A completion must carry the current lease token. A worker that was presumed dead and comes back cannot complete a task that has since been re-leased.
- **Database time** (`now()`) for leases, timers and timeouts, so nodes with skewed clocks agree.
- **Pure domain core.** `conductor-core` has no Spring, JDBC or gRPC; the reducer is a sealed-interface `switch`, unit-tested in milliseconds.
- **Virtual threads** make a blocked long-poll cheap, so the code stays blocking and simple (no reactive stack).

## Guarantees
| What | Guarantee | Mechanism |
|---|---|---|
| History transitions | Exactly once | One transaction per transition, workflow row locked first; unique `(workflow_id, seq)`; fenced completions |
| Workflow completion | Exactly once | `status = 'RUNNING'` checked inside the locked transaction |
| Activity execution | At least once | Retries after a lost lease. Activities get a stable idempotency key `{workflow_id}/{activity_seq}` to deduplicate downstream |
| Signals | Exactly once per `Idempotency-Key` | The key is recorded in history and checked under the workflow lock |
| Kafka events | At least once, ordered per workflow | Transactional outbox; deduplicate on `(workflowId, seq)` |
| Determinism | Violations are detected, not silently applied | Replay checks each command against the recorded event at the same seq |

Each row is covered by integration tests against real Postgres (no mocks, no H2), described in the [learning notes](docs/learning). The precise statements and their limits are in [SPEC.md §6.4](SPEC.md).

## Quickstart (development)

Prerequisites: Java 21 or newer, Docker. Maven comes from the included wrapper.

```powershell
# Start Postgres (host port 5433) and Kafka (host port 9094)
docker compose -f deploy/docker-compose.yml up -d --wait

# Build and run all tests (integration tests use Testcontainers, so Docker must be running)
.\mvnw.cmd verify

# Run the engine
.\mvnw.cmd -pl conductor-server spring-boot:run
curl http://localhost:8080/actuator/health
```

On macOS/Linux, use `./mvnw` instead of `.\mvnw.cmd`.

`verify` includes the fault-injection suite. The chaos test runs 200 workflows (each with activities and a durable timer) while workers crash at random protocol points and the engine process is killed three times, and takes under a minute. Tune it with `-Dchaos.workflows=N` and replay a run's fault decisions with the `-Dchaos.seed=...` value it logs. Engine recovery times are written to `conductor-server/target/recovery-times.csv`.

Send a signal to a running workflow (e.g. a human approval). The `Idempotency-Key` header makes retries safe: a repeat returns `200` and records nothing.
```powershell
curl -X POST http://localhost:8080/api/v1/workflows/<id>/signals/approve `
     -H "Content-Type: application/json" -H "Idempotency-Key: approval-1" -d '{"approver":"dana"}'
```

## Multiple engine nodes and the Kafka event stream

Engine nodes are stateless: run as many as you like against one Postgres. `MultiNodeIT` runs three engine JVMs and checks that no activity is dispatched twice, and that SIGKILLing one node mid-flight loses nothing. Postgres `LISTEN/NOTIFY` wakes a waiting poll on any node when work commits on another: cross-node dispatch p50 is 12.5 ms vs 989.9 ms with the 1 s re-check alone, measured on one dev machine ([docs/benchmarks.md](docs/benchmarks.md)).

Every history event is published to the Kafka topic `conductor.workflow-events` through a transactional outbox: committed events are never lost, rolled-back ones never appear, and each workflow's events arrive in order (keyed by workflow id). Delivery is at-least-once, so deduplicate on `(workflowId, seq)`. Design: [SPEC.md §4.4](SPEC.md).

Compose starts Kafka next to Postgres. The containerized engine (`--profile engine`, see below) runs the outbox relay; a locally run engine does not unless you set `conductor.outbox.enabled=true`. Watch the stream:
```powershell
docker compose -f deploy/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 --topic conductor.workflow-events --from-beginning --property print.key=true
```

## Python SDK and demo

Workflows in Python are plain `async` code; the SDK replays them deterministically from history
([sdk-python/README.md](sdk-python/README.md)). The demo is an AI research agent: an LLM drafts a report,
a human approves it with a signal, then it is published. Hard-kill the worker mid-draft or while it waits for
approval and it resumes without redoing finished work
([examples/research_agent](sdk-python/examples/research_agent/README.md)). It uses a mock LLM by default;
the real Claude API is opt-in.

```powershell
docker compose -f deploy/docker-compose.yml --profile engine up -d --build --wait   # builds the engine image; :8080 / :9090
cd sdk-python; .\.venv\Scripts\Activate.ps1
pytest                                    # unit + integration (conformance, worker, demo kill tests)
python -m examples.research_agent         # the demo worker; see its README for the curl steps
```

## Observability

```powershell
docker compose -f deploy/docker-compose.yml --profile engine --profile observability up -d --build --wait
```

- **Grafana** at http://localhost:3000 opens on the Conductor dashboard: throughput, workflow and activity outcomes, queue depth, age of the oldest ready task, schedule-to-start p50/p99, transition latency, outbox backlog, DB pool.
- **Jaeger** at http://localhost:16686. Each workflow is one trace, from the client's request through every engine step and every worker attempt (Java and Python), even across restarts and days of waiting. Run the demo worker with `$env:OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:4318"` (needs `pip install -e ".[otel]"`) to see its spans too.
- **Prometheus** at http://localhost:9091. The engine exposes `/actuator/prometheus`.
- The compose engine logs JSON with `workflow_id`, `task_id` and `traceId` fields, so a log line leads to its trace.

Metric names and the trace design: [SPEC.md §8](SPEC.md).

## Kubernetes

The Helm chart (`deploy/helm/conductor`) runs 2 engine nodes, the demo worker and (for local clusters) a Postgres. Its `helm test` runs the demo workflow end to end inside the cluster. Try it on [kind](https://kind.sigs.k8s.io/) (Docker, kind, helm and kubectl needed; free, all local):

```bash
deploy/kind/smoke-test.sh          # Git Bash on Windows: creates the cluster, builds and loads the images, installs, runs helm test
kubectl --context kind-conductor port-forward svc/conductor-engine 8080:8080
kind delete cluster --name conductor
```

`deploy/terraform` describes the AWS version: a VPC, EKS, RDS Postgres, ECR, and the same chart pointed at RDS. It is checked with `terraform fmt` and `validate` only, never applied here, because it costs money ([deploy/terraform/README.md](deploy/terraform/README.md)). Design: [SPEC.md §9](SPEC.md).

## Performance

Measured on one Windows dev machine (i5-13400F, 16 GB, Postgres 17 in Docker Desktop), with a 3-activity
workflow, 60 workflows in flight, and two runs per configuration. Full method, raw CSVs and caveats are in
[docs/benchmarks.md](docs/benchmarks.md).

| | Workflows/s (mean) | p50 / p99 start-to-complete |
|---|---:|---:|
| 1 engine node | 68.4 | 758–826 / 958–1026 ms |
| 3 engine nodes | 84.0 | 388–504 / 670–757 ms |
| 1 node, DB pool raised from 10 to 30 | 97.2 | 438–439 / 577–581 ms |

- **Engine SIGKILLed under load, 3 nodes:** the survivors keep completing workflows without a pause. Every
  workflow that was in flight finishes within 11.4–11.6 s (3.5–4.0 s with 2 s lease timeouts). The benchmark asserts that
  every started workflow completes.
- **Single node killed and restarted:** completions resume about 4.6 s after the kill, and all in-flight
  workflows finish within 6.2 s.
- **What limits it:** each transition holds a database connection for about a dozen round trips, so the
  connection pool saturates first. Profiling also found a thundering herd in poll wake-ups; fixing it raised
  throughput by 28% at 10 workflows in flight. On this one machine, extra nodes add fault tolerance more than
  throughput.

## Limitations

Conductor is a learning-sized engine. The main gaps (all in [SPEC.md §10](SPEC.md), with the standard fixes):
- **Full history replay** on every workflow task (no sticky cache), unbounded history (no continue-as-new),
  and no workflow code versioning.
- **One Postgres primary** is the write ceiling and a single point of failure. Throughput is bound by
  connection round trips, and the benchmarks above come from one machine, not a cluster.
- **`LISTEN/NOTIFY`** costs about 13% of throughput at saturation. It earns its keep at low load
  (cross-node dispatch in ~12.5 ms instead of ~1 s) and can be turned off.
- **Activities run at least once.** Exactly-once side effects need the downstream system to deduplicate on
  the idempotency key the SDK provides.
- **Never deployed to AWS:** the Terraform is validated but never applied (it costs money).

## Project layout
| Path | Contents |
|---|---|
| `conductor-core/` | Pure domain logic: events, state reducer, retry policy |
| `conductor-proto/` | gRPC/protobuf worker protocol |
| `conductor-server/` | Spring Boot engine: REST API, gRPC service, persistence |
| `conductor-testkit/` | Java test worker for integration and chaos tests |
| `sdk-python/` | Python SDK, research-agent demo |
| `conformance/` | Scenarios both SDKs must replay to identical histories |
| `deploy/` | Dockerfiles, Docker Compose, Helm chart, kind smoke test, Terraform |
| `docs/learning/` | Per-milestone design notes |

## Roadmap
- [x] M0: Scaffold (Maven modules, Compose Postgres, CI)
- [x] M1: Event-sourced persistence and REST API
- [x] M2: gRPC worker protocol, leases, retries, timeouts
- [x] M3: Crash recovery and fault-injection tests
- [x] M4: Sagas, durable timers, signals
- [x] M5: Python SDK and AI research-agent demo
- [x] M6: Multi-node scaling and Kafka event stream
- [x] M7: Observability
- [x] M8: Docker, Helm, Terraform
- [x] M9: Load testing and benchmarks

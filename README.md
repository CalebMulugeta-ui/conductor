# Conductor

**A durable workflow engine for AI agents.** Long-running, multi-step workflows (LLM calls, human approvals, external APIs) survive worker and server crashes. Every step's outcome is persisted to an event log, and execution resumes from the last checkpoint without re-running completed steps.

> 🚧 Work in progress. See the [roadmap](#roadmap).

## Features (planned)
- Event-sourced workflow state in PostgreSQL. Workflow transitions happen exactly once.
- gRPC worker protocol with task leases, heartbeats, retries with exponential backoff, and timeouts
- Crash recovery via deterministic replay, verified by fault-injection tests
- Sagas with compensation, durable timers, human-approval signals
- Python SDK with `@workflow` / `@activity` decorators
- Horizontally scalable engine nodes (they coordinate only through Postgres), Kafka event stream via a transactional outbox
- OpenTelemetry tracing, Prometheus metrics, Grafana dashboards
- Helm chart and Terraform for AWS (EKS + RDS)

## Architecture
See [SPEC.md](SPEC.md) for the full design: components, data model, protocols and delivery guarantees.

## Quickstart (development)

Prerequisites: Java 21, Docker. Maven comes from the included wrapper.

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
- [ ] M9: Load testing and benchmarks

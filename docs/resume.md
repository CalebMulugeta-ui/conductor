# Resume bullets

Every number below is a measurement recorded in [benchmarks.md](benchmarks.md), with its hardware and
method. They come from one dev machine (engine nodes, Postgres and workers on a single i5-13400F), so say
"on a single machine" if asked, and don't present them as cluster numbers.

## Project entry

**Conductor: durable workflow engine for AI agents** · Java 21, Spring Boot, PostgreSQL, gRPC, Kafka, Python,
Kubernetes · [github.com/CalebMulugeta-ui/conductor](https://github.com/CalebMulugeta-ui/conductor)

- Built an event-sourced workflow engine (a small Temporal) in Java 21. Multi-step AI-agent workflows survive
  worker and engine crashes and resume from history without re-running finished steps.
- Designed exactly-once state transitions on PostgreSQL, using row locks, `SKIP LOCKED` work queues and
  lease-token fencing. Verified them with fault-injection tests that SIGKILL workers and engine processes
  mid-flight.
- Scaled to stateless multi-node operation. Postgres `LISTEN/NOTIFY` cut cross-node task dispatch p50 from
  990 ms to 12.5 ms. When a node is killed under load, the surviving nodes keep completing workflows with no
  pause, and all in-flight work finishes within 4 s with 2 s lease timeouts.
- Load-tested a 3-activity workflow at 1 and 3 nodes, reaching 84 workflows/s. Profiled the bottleneck with
  thread dumps, `pg_stat_activity` sampling and pool metrics, and traced it to connection-pool saturation.
  Found and fixed a thundering-herd wake-up bug, which raised throughput by 28% and cut p50 latency by 22%
  at 10 workflows in flight.
- Shipped a Python SDK (deterministic replay, `@workflow`/`@activity` decorators) and an AI research-agent
  demo with human approval (the LLM step is a deterministic mock by default, with the Claude API as an
  opt-in). Added OpenTelemetry traces, Prometheus metrics, Grafana, a Helm
  chart tested on kind, Terraform for EKS and RDS, and GitHub Actions CI.

## Where each number comes from

| Claim | benchmarks.md section | Value |
|---|---|---|
| Cross-node dispatch p50, 990 ms → 12.5 ms | M6 | 989.9 ms re-check only, 12.5 ms with LISTEN/NOTIFY |
| No pause when a node is killed | M9, recovery | first completion 0.00–0.02 s after the kill (3 nodes) |
| In-flight work done within 4 s, 2 s leases | M9, recovery | drain 3.52 / 4.04 s |
| 84 workflows/s at 3 nodes | M9, steady state | mean of 6 samples, range 78.7–89.7 |
| +28% throughput, −22% p50 after the herd fix | M9, diagnosis step 5 | 31.0–31.5 → 39.8–40.4 /s; p50 260.8–264.0 → 204.2–204.9 ms |

## Shorter variants

- Built a durable workflow engine in Java and PostgreSQL that survives worker and engine crashes. It
  sustained 84 workflows/s on 3 nodes in a single-machine load test.
- Diagnosed a connection-pool bottleneck and a thundering-herd bug in a long-polling task queue. The fix
  raised throughput by 28% at low load.

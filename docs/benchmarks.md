# Benchmarks

Every performance number quoted anywhere in this repo (README, resume, learning notes) must come from a
measurement recorded here, with the hardware, configuration and raw results. M9 adds the throughput,
end-to-end latency and recovery-time load tests.

## Test machine

| | |
|---|---|
| CPU | Intel Core i5-13400F (10 cores / 16 threads) |
| RAM | 16 GB (Docker Desktop VM: 7.7 GB) |
| OS | Windows 11 Home 10.0.26200 |
| Docker | 29.10.1, Docker Desktop on WSL2 |
| JDK | Oracle Java 21.0.9 |
| Postgres | `postgres:17-alpine` in Docker (Testcontainers), default settings |

Engine nodes run as separate JVMs on the same machine (`-Xmx512m -XX:TieredStopAtLevel=1`), so these are
single-machine numbers: no network between nodes and the database, and every process competes for the same
CPU.

## M6: cross-node dispatch latency, with and without LISTEN/NOTIFY

**Question.** A worker long-polls node B. A workflow is started through node A. How long until B hands the
workflow's first task to the worker? Without LISTEN/NOTIFY, B only notices work committed elsewhere at its
next periodic re-check.

**Method.** `DispatchLatencyBenchmarkIT` (opt-in: `-Dbench=true`). Two engine nodes, one worker (2 workflow
pollers) connected to node B, production poll settings (`recheck-interval=1s`, `long-poll-timeout=30s`).
Latency = `WorkflowTaskStarted.timestamp − WorkflowExecutionStarted.timestamp`, both **database** times,
so client-side and JVM clock effects are excluded. Workflows run strictly one at a time: 20 warm-up starts
via node B, then 100 via B (same node) and 100 via A (cross-node). Run once per configuration
(`conductor.poll.listen-notify=false`, then `true`), fresh nodes each time.

**Results** (2026-12-10, n = 100 per row, milliseconds):

| Scenario | p50 | p90 | p99 | max | mean |
|---|---:|---:|---:|---:|---:|
| same node, re-check only | 5.3 | 6.3 | 7.5 | 8.0 | 5.5 |
| **cross-node, re-check only** | **989.9** | 999.8 | 1005.0 | 1006.9 | 658.5 |
| same node, LISTEN/NOTIFY | 5.9 | 7.0 | 8.8 | 12.1 | 6.1 |
| **cross-node, LISTEN/NOTIFY** | **12.5** | 20.9 | 23.5 | 49.1 | 13.9 |

Raw CSV (`conductor-server/target/benchmarks/dispatch-latency.csv`):

```
timestamp,scenario,n,p50_ms,p90_ms,p99_ms,max_ms,mean_ms
2026-12-10T16:51:16.386835200Z,same-node (recheck-only),100,5.3,6.3,7.5,8.0,5.5
2026-12-10T16:52:26.334026700Z,cross-node (recheck-only),100,989.9,999.8,1005.0,1006.9,658.5
2026-12-10T16:52:36.967448500Z,same-node (listen-notify),100,5.9,7.0,8.8,12.1,6.1
2026-12-10T16:52:42.412290300Z,cross-node (listen-notify),100,12.5,20.9,23.5,49.1,13.9
```

**Reading it.**
- Without NOTIFY, cross-node dispatch is bounded by the re-check interval (1 s). The p50 sits near the full
  interval rather than half of it because starts are issued one at a time: each start lands just after the
  previous dispatch, which itself happened at a re-check tick, so it waits almost a whole cycle. With
  randomly timed arrivals the expected wait would be about half an interval (the mean, 658 ms, shows the
  spread). Either way, it is paid on every step that crosses nodes, which behind a load balancer is most of
  them.
- With NOTIFY, cross-node dispatch is about 7 ms slower than same-node at the median (Postgres delivering
  the notification after commit, plus the listener's wake-up), and its p50 is roughly 80× lower than with
  re-check only (12.5 vs 989.9 ms).
- Same-node latency is unchanged by NOTIFY within noise (5.3 vs 5.9 ms p50): the node also receives its own
  notification, which costs at most one extra empty re-check.

**Not measured here.** Cost under load. `NOTIFY` takes a database-wide lock while committing, which
serializes the commits of transactions that issued one; at high transition rates that can cap throughput.
M9's load test should compare throughput with `listen-notify` on and off before this setting is claimed to
be free.

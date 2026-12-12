# Benchmarks

Every performance number quoted anywhere in this repo (README, resume, learning notes) must come from a
measurement recorded here, with the hardware, configuration and raw results. M9 adds the throughput,
end-to-end latency and recovery-time load tests.

## Test machine

| | |
|---|---|
| CPU | Intel Core i5-13400F (10 cores / 16 threads) |
| RAM | 16 GB (Docker Desktop VM: 16 CPUs, 7.7 GB) |
| OS | Windows 11 Home 10.0.26200 |
| Docker | 29.10.1, Docker Desktop on WSL2 |
| JDK | M6: Oracle Java 21.0.9. M9: Temurin 25.0.5.1 (the code targets Java 21; this is the runtime the tests and engine JVMs ran on) |
| Postgres | `postgres:17-alpine` in Docker (Testcontainers), default settings |

Engine nodes run as separate JVMs on the same machine (M6: `-Xmx512m -XX:TieredStopAtLevel=1`; M9: `-Xmx1g`, full JIT), so these are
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
be free. *(Answered in M9 below: under saturating load at 3 nodes, NOTIFY costs about 13% of throughput.)*

## M9: throughput, end-to-end latency and recovery under load

**Question.** How many 3-activity workflows per second does Conductor complete at 1 and 3 engine nodes, with
what start-to-complete latency, and how long does it take to recover when an engine node is SIGKILLed under
load?

### Method

`LoadBenchmarkIT` (opt-in: `-Dbench=true`; filter scenarios with `-Dbench.only=name,...`):
```powershell
.\mvnw.cmd -pl conductor-server -am verify -Dbench=true -Dit.test=LoadBenchmarkIT -Dtest=NoUnitTests `
  -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false
```

- **Workflow:** `Load` runs three sequential activities (`step1` → `step2` → `step3`). Each activity
  returns its input, so the numbers measure the engine (20 history events per workflow, appended in 12 transactions,
  plus 3 activity leases), not the work.
- **Engine:** 1 or 3 separate engine JVMs (`-Xmx1g`) on one Postgres 17 (Testcontainers, default settings,
  a fresh database per scenario). Default engine settings: Hikari pool of **10** connections per node,
  1 s poll re-check, `LISTEN/NOTIFY` on unless stated.
- **Workers:** Java testkit workers in the test JVM, 30 workflow pollers and 30 activity pollers in total,
  split evenly across one worker per node.
- **Load: closed loop, 60 workflows in flight.** A new workflow starts each time one completes. Starts go
  round-robin across the nodes over REST.
- **Measurement:** 15 s warm-up, then a 30 s window. **Throughput** = workflows whose `closed_at` falls in
  the window ÷ window length. **Latency** = `closed_at − created_at` of those workflows, both database
  times, nearest-rank percentiles.
- **Recovery** (scenarios named `recovery-*`): after the window, SIGKILL one node and keep the load running
  for 40 s more.
  - *1 node:* the node is restarted at once (as Kubernetes would restart the pod). The workers keep running
    and retry their completions until the engine answers again.
  - *3 nodes:* the node stays dead **and its worker dies with it** (as if they shared a pod or host). A
    replacement worker connects to a survivor. Tasks the dead worker had leased are recovered only when
    their lease expires: the workflow-task timeout and each activity's start-to-close timeout are both
    10 s, or 2 s in `recovery-3-nodes-2s-timeouts`.
  - **Recovery time (drain)** = from the kill (database `clock_timestamp()`) until the *last* workflow that
    was in flight at the kill has completed. Also recorded: time to the first completion after the kill,
    and the engine's restart time.
- After every scenario the test asserts that **every started workflow completed**.
- The suite was run **twice** back to back (2026-12-12, about 8.5 minutes each). The machine was otherwise
  idle, apart from the compose stack (engine, Postgres, Kafka, OTel collector), which was idle: under 1.5%
  CPU in total.

### Results

Steady state. The `recovery-*` scenarios measure the same steady state before their kill, so they add
samples; the lease timeout does not affect the happy path.

| Configuration | Samples | Workflows/s, mean (range) | p50 latency (range) | p99 latency (range) |
|---|---:|---:|---:|---:|
| **1 node** (pool 10) | 4 | **68.4** (66.5–69.3) | 758–826 ms | 958–1026 ms |
| **3 nodes** (pool 10 each) | 6 | **84.0** (78.7–89.7) | 388–504 ms | 670–757 ms |
| 3 nodes, `listen-notify=false` | 2 | 96.3 (96.0–96.5) | 382–392 ms | 580–628 ms |
| 1 node, pool **30** | 2 | 97.2 (95.2–99.2) | 438–439 ms | 577–581 ms |

Recovery after SIGKILL of one engine node (run 1 / run 2):

| Scenario | In flight at kill | First completion after kill | Engine restart | **Drain** (last in-flight workflow done) |
|---|---:|---:|---:|---:|
| 1 node, restarted | 54 / 56 | 4.59 / 4.74 s | 4.30 / 4.54 s | **6.11 / 6.23 s** |
| 3 nodes, 10 s timeouts | 31 / 39 | 0.01 / 0.00 s | (not restarted) | **11.55 / 11.39 s** |
| 3 nodes, 2 s timeouts | 39 / 42 | 0.02 / 0.02 s | (not restarted) | **3.52 / 4.04 s** |

Completions per second around the kill, run 1 (second 0 = the kill; full timelines in the CSVs):

```
                     -2  -1   0   1   2   3   4   5   6   7   8   9  10  11  12  13  14
1 node, restarted    66  66   -   -   -   -  17  42  53  55  62  63  69  65  63  72  66
3 nodes, 10 s        83  75  58  64  59  65  56  63  63  67  67  62  61  61  76  69  74
3 nodes, 2 s         89  89  71  78  84  77  82  91  85  93  87  84  82  74  85  89  87
```

Raw results: [m9-load-run1.csv](benchmarks/m9-load-run1.csv), [m9-load-run2.csv](benchmarks/m9-load-run2.csv),
[m9-recovery-timeline-run1.csv](benchmarks/m9-recovery-timeline-run1.csv),
[m9-recovery-timeline-run2.csv](benchmarks/m9-recovery-timeline-run2.csv). Run 1's load CSV:

```
timestamp,scenario,nodes,listen_notify,timeout_s,completed,window_s,workflows_per_s,p50_ms,p90_ms,p99_ms,max_ms,in_flight_at_kill,drain_s,first_completion_s,restart_s
2026-12-12T02:16:22.439980200Z,throughput-1-node,1,true,10,2073,30.0,69.1,791.4,895.6,1013.4,1100.3,,,,
2026-12-12T02:17:18.284593800Z,throughput-3-nodes,3,true,10,2512,30.0,83.7,437.3,538.1,719.6,872.4,,,,
2026-12-12T02:18:14.346769Z,throughput-3-nodes-no-notify,3,false,10,2883,30.0,96.0,381.8,461.6,628.2,700.9,,,,
2026-12-12T02:19:05.236951600Z,throughput-1-node-pool-30,1,true,10,2977,30.0,99.2,437.9,515.6,581.2,652.9,,,,
2026-12-12T02:20:40.784257Z,recovery-1-node,1,true,10,2066,30.0,68.8,757.7,862.6,957.8,1110.0,54,6.11,4.59,4.30
2026-12-12T02:22:16.677563800Z,recovery-3-nodes,3,true,10,2363,30.0,78.7,387.9,467.0,673.9,878.5,31,11.55,0.01,0.00
2026-12-12T02:23:52.832307500Z,recovery-3-nodes-2s-timeouts,3,true,2,2694,30.0,89.7,459.0,551.0,669.8,763.6,39,3.52,0.02,0.00
```

### Reading it

- **One node is bound by its connection pool, not by CPU or Postgres.** At the end of every 1-node window,
  49–60 threads were waiting for one of the 10 connections (`hikaricp_connections_pending`). A pool of 30
  on the same single node gives 97 workflows/s instead of 68 (+42%) and roughly halves p50 latency.
- **Three nodes give 1.23× the throughput of one** (84.0 vs 68.4/s). With three pools there are 30
  connections in total, and only about 10 threads wait per node, but three JVMs, the workers and Postgres all
  share one 10-core machine. One node with a 30-connection pool does as well or better (97.2/s). On one
  machine, extra nodes buy fault tolerance (the recovery rows) more than throughput; the scaling claim is
  only as good as this hardware.
- **`LISTEN/NOTIFY` costs about 13% of throughput at saturation** (84.0 vs 96.3/s at 3 nodes). Under
  saturating load the queues are never empty, so a poll finds work without being woken, and notifications
  are pure overhead: a commit-time lock in Postgres, plus wake-ups on every node for every task. Its value
  is at *low* load, where it cuts cross-node dispatch from a ~1 s re-check to ~12.5 ms (M6). That is the
  trade-off behind the `conductor.poll.listen-notify` switch (SPEC §10).
- **Latency at this load is mostly queueing.** In the 1-node run, a workflow's steps averaged about
  100 ms waiting for a worker to pick up each workflow task, 53 ms per workflow task and 60 ms per activity
  (log breakdown of consecutive history events). These are latencies *at 60 in flight*. A closed loop never
  pushes past saturation, so it does not show how latency grows when arrivals outpace capacity
  (coordinated omission).
- **Recovery.**
  - *1 node:* no workflow completes until the engine is back (about 4.5 s of JVM and Spring startup). Then
    the workers' retried completions land on the restarted engine, and the last in-flight workflow is done
    about 6.2 s after the kill. No lease has to expire, because the workers survived and their lease tokens
    are still valid in Postgres.
  - *3 nodes:* the survivors never stop completing workflows (first completion after the kill: 0.00–0.02 s).
    The workflows whose tasks the dead worker held wait out their lease, so the drain time tracks the
    timeout: about 11.5 s with 10 s timeouts and 3.5–4.0 s with 2 s timeouts. Throughput dips to about
    two-thirds while those workflows are stuck, partly because in a closed loop each stuck workflow holds
    one of the 60 slots. Shorter timeouts recover faster but presume a slow worker dead sooner. That
    trade-off is why long activities should heartbeat (SPEC §6.4).

### Diagnosis: what limits throughput (before the official runs)

These runs used 1 node, the same workflow and **10 s windows** unless stated, so they are less precise
than the tables above. They are kept because they are how the bottleneck was found.

**1. Throughput stops growing past ~60 in flight.** (Before the wake-up fix below.)

| In flight | Workflows/s | p50 |
|---:|---:|---:|
| 20 | 43.8 | 381 ms |
| 60 | 59.8 | 909 ms |
| 120 | 59.9 | 1918 ms |

Doubling the load from 60 to 120 doubled latency and added nothing: by Little's law, a saturated system.
Host CPU was about 71% busy, so CPU was not the limit.

**2. Where the time goes.** At 20 in flight, Hikari reported 30,265 connection acquisitions with
721 s of total waiting, 51 threads pending and the pool at its maximum of 10. A transition took 10.5 ms on
average. Sampling `pg_stat_activity` showed the connections mostly in `idle in transaction`, waiting on
the client (546 of ~900 samples). A thread dump of the engine showed ~46 virtual threads parked in
Hikari's `ConcurrentBag.borrow` and the ~10 connection holders blocked in socket reads. So connections
spend their time on network round trips, and everyone else waits for a connection.

**3. Round trips through Docker Desktop are slow.** `pgbench` against the compose Postgres, from the
Windows host (through Docker Desktop's port forwarding) and from inside the container:

| Test | From host | Inside container |
|---|---:|---:|
| `SELECT 1`, 1 client, latency | 0.336 ms | 0.100 ms |
| `SELECT 1`, 10 clients, latency | 0.556 ms | 0.162 ms |
| `-N` writes, 1 client | 2.517 ms (397 tps) | 1.372 ms (729 tps) |
| `-N` writes, 10 clients | 3.893 ms (2,569 tps) | 1.880 ms (5,318 tps) |

A transition is about a dozen statements in one transaction, and the engine runs on the host, so each one
pays roughly 3× the in-container round trip. (Settings: `synchronous_commit=on`, `fsync=on`,
`wal_sync_method=fdatasync`.)

**4. Experiments at 60 in flight.**

| Change | Workflows/s | Pool wait (total) | Pending at end |
|---|---:|---:|---:|
| baseline (30 + 30 pollers) | 64.5 | 1045 s | 53 |
| 6 + 6 pollers | 56.9 | 32 s | 0 |
| `listen-notify=false` | 70.1 | 1030 s | 51 |
| pool 30 | 91.0 | 617 s | 37 |

Fewer pollers removed almost all pool *waiting* but not the ceiling: the waiting came from somewhere other
than the limit (see 5). Only a bigger pool moved the ceiling: **the system is pool-bound.**

**5. A thundering herd, found and fixed.** A new task woke *every* poll waiting on its queue
(`signalAll`). Each woken poll borrowed a connection to try to lease the one task, and all but one found
nothing. The fix (commit `0b530e1`, SPEC §5.2) wakes one poll per task, and a poll that gets a task passes
the wake-up on. At 10 in flight, with 60 + 60 pollers and 20 s windows, two runs each (Hikari and
transition counters cover the whole run, warm-up included):

| | Workflows/s | p50 | Connection acquisitions | Transitions | Acquisitions per transition |
|---|---:|---:|---:|---:|---:|
| before (wake all), run 1 | 31.5 | 260.8 ms | 101,805 | 9,616 | 10.6 |
| before (wake all), run 2 | 31.0 | 264.0 ms | 100,416 | 9,562 | 10.5 |
| **after (wake one + baton), run 1** | **40.4** | **204.2 ms** | 86,020 | 12,213 | **7.0** |
| **after (wake one + baton), run 2** | **39.8** | **204.9 ms** | 85,857 | 12,066 | **7.1** |

So below saturation the fix gives +28% throughput and −22% p50 latency. At saturation it changed nothing
(64.6 vs 64.5/s): there, nearly every acquisition is real work (about 950 acquisitions/s for about 975
transitions/s), and the pool is simply full. About 7 acquisitions per transition at low load is still more
than one. Candidates: reads outside the transition's transaction, empty lease attempts after a
notification, and the re-check. Not yet investigated (SPEC §10).

### Caveats

- **One machine.** Engine nodes, Postgres, the workers and the load generator share one 10-core CPU and
  one disk. There is no network between the nodes and the database, except Docker Desktop's port forwarding,
  which makes each round trip about 3× slower than it is inside the container (see the diagnosis, step 3).
- **Postgres has default settings** and runs in a container on WSL2.
- **Closed loop.** Latency is measured at a fixed load of 60 in flight, not at a fixed arrival rate.
- **Trivial activities.** Real activities (LLM calls) take seconds, so in practice workers, not the
  engine, are the bottleneck. These numbers measure the engine's coordination cost.
- **Workers run in the test JVM** and reconnect instantly, which a real deployment won't.
- **Two runs per scenario.** The ranges above are the only variance estimate.

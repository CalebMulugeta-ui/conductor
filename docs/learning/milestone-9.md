# Milestone 9: Load test and polish

## What was built

M9 answers "how fast is it, and what happens when a node dies under load?" with measurements instead of
claims. Answering it turned up a real bug.

**Load benchmark** (`conductor-server/src/test/java/dev/conductor/server/chaos/`)
- `LoadGenerator`: a closed-loop driver. It keeps N workflows in flight, starting a new one each time one
  completes. It learns about completions by polling `workflow_executions.closed_at` every 20 ms, not by
  asking the engine.
- `LoadBenchmarkIT`: opt-in (`-Dbench=true`). It runs seven scenarios, each on a fresh database:
  - throughput at 1 and 3 nodes;
  - 3 nodes with `LISTEN/NOTIFY` off;
  - 1 node with a 30-connection pool;
  - recovery after SIGKILL at 1 node (restarted) and 3 nodes (left dead), with 10 s and 2 s lease timeouts.

  It writes `target/benchmarks/load.csv` and `recovery-timeline.csv`, and asserts that every started
  workflow completed.
- `EngineProcess` gained per-instance JDBC URLs, JVM flags and an actuator URL; `WorkflowDb` gained a
  per-database constructor.

**A fix the benchmark found** (`TaskNotifier`, `WorkerTaskService`, SPEC §5.2)
- A new task now wakes **one** waiting poll instead of all of them.
- A poll that leases a task wakes one more poll before returning (the baton).
- A poll whose caller went away passes its wake-up on.
- New tests: `TaskNotifierTest` (unit) and a `CrossNodeWakeupIT` case for two tasks created in one
  transaction.

**Docs**
- `docs/benchmarks.md` M9 section: method, two runs of every scenario, raw CSVs in `docs/benchmarks/`, the
  diagnosis, caveats.
- README: architecture diagram (Mermaid), design overview, guarantees table, performance, limitations.
- SPEC §5.2 (wake-ups), §10 (three limitations, now measured).
- `docs/resume.md`: bullets citing only those measurements.

**Headline results** (one machine, 60 workflows in flight; full tables in `docs/benchmarks.md`)
- 68.4 workflows/s at 1 node, 84.0 at 3 nodes, 97.2 at 1 node with a 30-connection pool.
- Killing a node at 3 nodes: zero pause for the survivors. In-flight work drains in 11.4–11.6 s with 10 s
  timeouts, 3.5–4.0 s with 2 s timeouts.
- Killing the only node and restarting it: work resumes about 4.6 s after the kill and drains within
  6.2 s.

## Design choices, and why

### 1. A closed-loop load generator, and what it can't show
A closed loop (fixed concurrency) is the simplest generator that can't overload itself, and it matches how
workflow engines are used: a bounded number of agents running at once.
- **Cost:** it hides *coordinated omission*. When the system slows down, the generator slows its starts
  down too, so latency is only ever measured at that concurrency, never beyond saturation.
- **Alternative:** an open-loop generator (fixed arrival rate, e.g. wrk2 style) shows how latency grows
  as arrivals approach capacity, but it needs a rate per scenario and a queue in the generator.
- Instead, I swept concurrency (20, 60, 120) and documented the caveat.
- Little's law (throughput ≈ concurrency / latency) is the sanity check: going from 60 to 120 in flight
  doubled latency at the same throughput, which is what saturation looks like.

### 2. Measure with database time, from the database
Latency is `closed_at − created_at` and throughput is completions inside a window of `closed_at`, both
written by Postgres `now()`.
- The kill time is `SELECT clock_timestamp()`, not `now()`. `now()` is frozen at the start of a
  transaction; `clock_timestamp()` is the real time.
- **Why:** one clock for every node, and no client-side effects (the JVM's GC pauses, the HTTP client) in
  the numbers.
- **Alternative:** timing in the generator. That includes the REST call and the tracker's 20 ms polling
  interval, so it adds noise and depends on the generator's own clock.

### 3. Recovery = drain of the in-flight set, plus a timeline
"Recovery time" can mean many things.
- **Chosen:** the time from the kill until the *last* workflow that was in flight at that moment has
  completed. That is the worst case a user would see.
- Also recorded:
  - the first completion after the kill (does the system keep moving at all?);
  - the engine restart time;
  - completions per second, so a reader can see the dip and not just one number.
- The two kill scenarios deliberately differ:
  - *1 node:* workers survive the engine crash, retry their completions, and no lease needs to expire.
  - *3 nodes:* the victim's worker dies with it, so its tasks wait out their lease timeout.
- That's why the 3-node drain tracks the timeout (11.5 s vs 3.5–4.0 s) and the 1-node drain tracks the
  restart.

### 4. Run every scenario twice and report ranges
The first run showed ±7% spread between 3-node samples, so single-run comparisons like "notify on vs off"
could have been noise. I ran the suite twice back to back.
- The recovery scenarios' pre-kill windows add samples, because the happy path doesn't depend on the
  lease timeout.
- The tables report means *and* ranges. A difference smaller than the range (e.g. 1-node pool-30 vs 3
  nodes) is described as "as well or better", not as a win.

### 5. The benchmark lives with the multi-JVM tests, not in a `loadtest/` module
SPEC originally planned a `loadtest/` module. The chaos tests already had what a load test needs:
- a harness that starts real engine JVMs and SIGKILLs them (`EngineProcess`);
- Testcontainers Postgres;
- the testkit worker;
- an HTTP client for the engine.

A separate module would have duplicated all of it or forced it into a shared library. The benchmark is
opt-in, so `verify` doesn't run it. SPEC §3.2 now says where it lives.

### 6. Diagnose before tuning
The first runs plateaued at ~60 workflows/s. Instead of trying settings, I collected evidence from every
layer:
- **Host CPU:** ~71%, so CPU was not the limit.
- **Engine metrics:** Hikari had 51 threads pending on a pool of 10, with 721 s of total acquisition
  wait.
- **`pg_stat_activity` sampling:** connections mostly `idle in transaction`, waiting on the *client*.
- **Thread dump** (`jcmd Thread.dump_to_file`, which includes virtual threads): ~46 virtual threads parked
  in Hikari's `ConcurrentBag.borrow`, and the 10 holders blocked in socket reads.
- **pgbench**, from the host and from inside the container: Docker Desktop's port forwarding makes each
  round trip ~3× slower.

**Conclusion:** a 10-connection pool × ~12 sequential statements per transition × slow round trips.

Then one experiment per hypothesis:

| Experiment | Throughput | Hypothesis |
|---|---|---|
| Fewer pollers | 56.9 vs 64.5 /s | Pollers waste connections. Pool *wait* vanished, but the ceiling stayed |
| NOTIFY off | 70.1 vs 64.5 /s | NOTIFY is the cap (a ~10% cost, not the cap) |
| Pool 30 | 91.0 vs 64.5 /s | **Confirmed** |

### 7. Wake one poll per task, and pass the baton
The "fewer pollers" experiment showed that most pool *waiting* came from polls, not from transitions.
Reading `TaskNotifier` explained it: `notifyNow` called `signalAll()`.
- One new task woke every waiting poll on that queue.
- Each woke, borrowed a connection, ran a `SKIP LOCKED` lease query, and all but one found nothing.
- At 30 pollers, each task cost up to 30 connection borrows.

**The fix has three parts, and each one is needed:**
1. **`signal()` instead of `signalAll()`.** One task, one wake-up.
2. **The baton.** One transaction can create several tasks for the same queue, e.g. a workflow task
   that schedules two activities. Postgres collapses identical `NOTIFY` payloads within one transaction,
   so the other node gets *one* notification for two tasks. With plain `signal()`, the second task waits
   for the 1 s re-check. So a poll that successfully leases a task signals once more before returning;
   the next poll either finds the second task or goes back to sleep. Cost: one extra wake-up per task,
   bounded, instead of N.
3. **Pass it on when the caller is gone.** A poll that wakes and then sees its gRPC caller has
   disconnected may have consumed the only wake-up for a real task, so it signals before exiting.

`wakeAll()` stays for listener reconnects (notifications may have been missed, so every poll must look)
and shutdown.

**Result:** below saturation (10 in flight), +28% throughput, −22% p50, and connection acquisitions per
transition down from 10.6 to 7.0. At saturation, no change. That is expected: there the pool is full of
real work, about 950 acquisitions/s for about 975 transitions/s.

### 8. Report the inconvenient numbers
Two results don't flatter the design.
- **3 nodes are only 1.23× one node on this machine,** and one node with a bigger pool does as well. On
  one 10-core machine, three JVMs, the workers and Postgres compete for the same CPU, so adding nodes
  buys fault tolerance more than throughput.
- **`LISTEN/NOTIFY` costs ~13% at saturation.** Under saturating load the queues are never empty, so
  wake-ups are pure overhead.

Both are in the README, the SPEC and the resume notes. Hiding them would make every other number less
credible, and "here's the trade-off and when it pays" is a better interview answer than a big number.

## Bugs and surprises caught along the way
- **The thundering herd** (above). It wasn't visible in any functional test: everything was correct, just
  wasteful.
- **Postgres collapses duplicate notifications within a transaction.** I found it while mutation-checking
  the wake-one fix. With `signal()` but no baton, the new `CrossNodeWakeupIT` case timed out on the
  second activity. Without that test, the fix would have quietly added up to 1 s of latency to
  parallel activities.
- **A stale `conductor-core` jar.** Running the benchmark with `-pl conductor-server` but without `-am`
  picked up an old core jar from `~/.m2`. The result was `NoSuchMethodError` and zero completions. Always
  build dependents with `-am`.
- **Docker Desktop's port forwarding** costs ~0.24 ms per round trip (0.336 ms from the host vs 0.100 ms
  inside the container). For a chatty transaction that is a large share of its time. On Linux, or with the
  engine in the same Docker network, these numbers would be better.
- **The JDK on PATH is 25, not 21.** The code targets 21, but the tests and engine JVMs ran on Temurin
  25.0.5.1, so benchmarks.md records the runtime actually used.

## Mutation checks (break it, the test must fail)

| Mechanism removed | Test | Result |
|---|---|---|
| `signal()` back to `signalAll()` | `TaskNotifierTest.eachNotificationWakesOneWaitingPoll` | Fails (all polls woke) |
| Baton removed (signal-only) | `CrossNodeWakeupIT.twoActivitiesScheduledInOneTransactionAreBothDispatchedPromptlyToPollsOnAnotherNode` | Fails (second poll times out; the re-check is 30 s in that test) |
| Original `signalAll()` | same `CrossNodeWakeupIT` case | Passes, as it should: wake-all was slow but never lost a wake-up |

The last row matters: the new IT guards against *losing* wake-ups, not against waste. The unit test guards
against waste.

## Alternatives considered (summary)

| Decision | Chosen | Alternatives | Why |
|---|---|---|---|
| Load model | Closed loop, 60 in flight | Open loop (fixed rate) | Can't overload itself; matches bounded agent concurrency. Coordinated omission documented |
| Timing source | Postgres `closed_at`/`created_at` | Client-side timers | One clock, no client noise |
| Recovery metric | Drain of the in-flight set, plus first completion and a timeline | Time to first completion only; time until throughput recovers | The worst case a user sees, with context |
| Herd fix | Wake one + baton | Keep wake-all and cap pollers; a matching service holding polls in memory | Minimal change, bounded extra wake-ups; a matching service is a rewrite (SPEC §10) |
| Pool size | Leave the default 10, document 30 | Raise the default | The right size depends on the database's `max_connections` across all nodes; a default that's safe for 3 nodes on a small RDS beats a benchmark-tuned one |
| Location | Test sources of `conductor-server` | A `loadtest/` module; Gatling or k6 | Reuses the multi-JVM harness; k6 can't SIGKILL engine JVMs or read the database |

## Known gaps (deliberately deferred)
- **~7 acquisitions per transition at low load.** Candidates: reads outside the transition's transaction,
  empty lease attempts after a wake-up, the re-check. Not investigated yet.
- **Fewer round trips per transition** (combining statements, a stored procedure, pipelining): the
  biggest remaining lever, not attempted.
- **No open-loop or multi-machine runs.** Real numbers need the engine, workers and Postgres on separate
  hosts (e.g. the Terraform'd EKS + RDS, which costs money and stays unapplied).
- **The M9 SPEC checkboxes** are left for the owner to tick after review.

## Interview questions

**1. Your benchmark found 3 nodes only 1.23× faster than one. Doesn't that mean horizontal scaling doesn't
work?**
It means this machine doesn't scale, and the numbers show why.
- One node is bound by its 10-connection pool, not CPU or Postgres. A 30-connection pool on one node gives
  97/s, as much as 3 nodes.
- Three nodes also have 30 connections, but three JVMs, the workers and Postgres share one 10-core CPU and
  one disk.
- The design scales out because nodes share nothing but Postgres, so the next ceiling is Postgres
  itself: write throughput and connections.
- On separate hosts I'd expect closer to linear until then, but I haven't measured that, so I don't
  claim it.
- What 3 nodes demonstrably bought here is availability: a SIGKILLed node caused zero pause for the
  survivors.

**2. How did you find the thundering herd, given that every test passed?**
- Correctness tests can't see waste. The symptom was 51 threads pending on the connection pool.
- An experiment with fewer pollers made almost all the pool waiting disappear (1045 s → 32 s) without
  changing the throughput ceiling. So the waiting came from polls, not from the transitions that limited
  throughput.
- Reading `TaskNotifier` showed `signalAll()`: one task woke every poll on the queue, and each borrowed a
  connection to find nothing.
- I fixed it by waking one poll and passing the baton, then measured it at low load, where it matters:
  +28% throughput, and acquisitions per transition from 10.6 to 7.0.

**3. Why isn't `signal()` alone enough? Why the baton?**
- Postgres collapses identical `NOTIFY` payloads sent within one transaction.
- A workflow task that schedules two activities on the same queue commits once and produces one
  notification on the other nodes, for two tasks.
- With plain `signal()`, one poll wakes, takes the first task, and the second waits for the 1 s
  re-check.
- With the baton, a poll that gets a task wakes one more poll, which finds the second task or sleeps
  again.
- It's bounded: at most one extra wake-up per task, instead of N.
- A poll whose caller disconnected also passes its wake-up on, because it may have consumed one meant for
  a real task.
- A test with two activities in one transaction, against another node, fails without the baton.

**4. What's wrong with closed-loop load testing, and why did you use it anyway?**
- *Coordinated omission:* when the system slows, a closed-loop generator slows its own starts, so it never
  measures latency beyond saturation. Requests that "would have arrived" during a stall are never sent,
  so the tail looks better than real users would see.
- I used it because it can't overload itself and it models bounded agent concurrency.
- I compensated by sweeping concurrency (20/60/120) and checking Little's law: past ~60 in flight,
  latency doubled at the same throughput.
- For SLO work I'd add an open-loop generator at fixed arrival rates.

**5. Recovery after killing a node took 11.5 s at 3 nodes but 6.2 s at 1 node. Why is the bigger cluster
slower?**
Because the two scenarios lose different things.
- **1 node:** only the engine dies. The workers keep their leased tasks and retry their completions until
  the restarted engine answers (~4.5 s of startup). Their lease tokens are still valid in Postgres, so
  nothing waits for a timeout.
- **3 nodes:** the victim's worker dies too, so the tasks it held can only be recovered when their
  leases expire. Drain time tracks the timeout: ~11.5 s with 10 s, 3.5–4.0 s with 2 s.
- Meanwhile the survivors never stopped: first completion 0.00–0.02 s after the kill.
- Shorter timeouts recover faster but declare slow workers dead sooner, risking duplicate execution.
  That's why long activities should heartbeat: a short heartbeat timeout detects death quickly without
  capping the activity's total run time.

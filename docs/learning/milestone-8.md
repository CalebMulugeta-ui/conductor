# Milestone 8: Deployment

## What was built

Until M8, Conductor ran in two places: Testcontainers inside the test JVM, and a compose file that packaged a jar built on the host. M8 makes it deployable: reproducible images, a Helm chart tested on a real Kubernetes cluster (kind), and the AWS infrastructure described in Terraform.

**Images** (SPEC §9.1)
- `deploy/engine.Dockerfile`, multi-stage:
  - JDK stage: compile with the Maven wrapper (BuildKit cache for `~/.m2`), then split the boot jar into layers.
  - Runtime stage: a JRE plus the four layers.
- `deploy/worker.Dockerfile`: the Python SDK and the demo worker (mock LLM).
- Both run as UID 10001. `.dockerignore` is an allowlist.
- Compose, the READMEs and CI no longer build a jar on the host. The Python CI job no longer installs a JDK.

**Helm chart** (`deploy/helm/conductor`, SPEC §9.2)
- Engine Deployment (2 replicas): startup, liveness and readiness probes; zero-downtime rolling updates; a `preStop` drain; a PodDisruptionBudget.
- One Service for REST and gRPC. Settings in a ConfigMap (the pods carry its checksum), the password in a Secret.
- Optional single-pod Postgres StatefulSet and demo worker.
- Hardened pods: non-root, read-only root filesystem, no capabilities, seccomp.
- `helm test` is a pod that runs the demo workflow end to end through the Service.
- `deploy/kind/smoke-test.sh`: creates the kind cluster, builds and loads the images, installs the chart, runs `helm test`.

**Terraform** (`deploy/terraform`, SPEC §9.3)
- Three-tier VPC over three AZs.
- EKS with a managed node group in the private subnets.
- Encrypted RDS Postgres 17, reachable only from the nodes.
- ECR repositories with immutable tags.
- The same Helm chart via the Helm provider, pointed at RDS.
- Validated, never planned or applied.

**CI** adds two jobs:
- `kubernetes`: lints the chart, creates a kind cluster on the runner, then builds both images, installs the chart and runs the smoke test.
- `terraform`: `fmt -check` and `init -backend=false` + `validate`.

**Tools.** kind 0.33, Helm 4.3 and Terraform 1.17 were installed with winget, per user, with the owner's approval. `kubectl` comes with Docker Desktop.

## Design choices, and why

### 1. Build the jar inside Docker (multi-stage), and split it into layers
Before M8 the image copied `conductor-server/target/*.jar` from the host. Two problems:
- The image depended on whatever was in your `target/` folder: a stale or half-compiled build, or the IDE's broken classes (M5/M6 found that the VS Code compiler writes into `target/`).
- Building it needed a JDK on the host.

Now `docker build` from a clean checkout always produces the same image. The JDK, Maven and sources stay in the build stage and never reach the runtime image.

**Layers.** A Spring Boot fat jar is ~60 MB, nearly all of it dependencies that rarely change. `java -Djarmode=tools extract --layers` splits it, and each part becomes its own image layer. A code change rebuilds and pushes only the application layer (a few hundred KB), and nodes that already have the dependency layer don't pull it again.
- **Alternative:** Jib or Buildpacks (`spring-boot:build-image`). They build layered images without a Dockerfile. I chose a Dockerfile because it's explicit and every line can be explained in an interview.
- **Cost:** a cold build downloads the Maven dependencies inside Docker. The BuildKit cache mount makes later builds reuse them.

### 2. Liveness doesn't check the database; readiness does
Spring Boot's liveness group says "the JVM is alive and not wedged". Readiness says "this node can serve traffic right now". If liveness included the database, a 30-second Postgres failover would fail every engine pod's liveness probe at once, and Kubernetes would restart all of them. The restarts add nothing (the database is the problem, not the JVM) and cost a cold start for every node. With the split, a DB outage marks pods not-ready, so they take no new requests and recover by themselves.
- The **startup probe** gives the JVM plus Flyway up to 2 minutes before liveness starts counting. Otherwise a slow first start (a big migration) gets killed for being "dead" and never finishes.

### 3. Rolling updates that drop nothing
Four mechanisms work together:
1. **`maxUnavailable: 0`, `maxSurge: 1`:** a new pod must be *ready* before an old one is stopped.
2. **`preStop: sleep 5`:** when a pod is deleted, removing it from the Service's endpoints and sending SIGTERM happen at the same time. Without the pause, kube-proxy can still route a new connection to a JVM that has started shutting down.
3. **Spring's graceful shutdown** finishes in-flight requests after SIGTERM.
4. **The engine's own guarantees cover the rest.** Workers retry a report that hits a stopping node (SPEC §5.2). An interrupted lease is re-delivered after it expires. Duplicate reports are rejected by the fencing token.

A PodDisruptionBudget extends the same protection to *voluntary* disruptions, such as a node drain during a cluster upgrade.

### 4. Two replicas run Flyway at the same time, and that's fine
Both engine pods run Flyway migrations on startup. Flyway takes a Postgres advisory lock before migrating, so one pod migrates while the other waits, finds the schema up to date, and continues. Migrations stay part of the deployable unit (no separate migration Job to keep in step).
- **Alternative:** a Helm `pre-upgrade` hook Job that runs migrations once. It's cleaner for big or slow migrations, and lets you separate DB permissions (the app user can't run DDL). It's worth doing at larger scale.

### 5. The bundled Postgres is a StatefulSet, written in-chart, and only for local use
- **StatefulSet, not Deployment:** a stable pod identity and its own PersistentVolumeClaim. More importantly, during an update it never runs two pods writing the same data directory (a Deployment's rolling update would briefly do exactly that).
- **No Bitnami dependency:** about 60 lines of YAML, no third-party chart or image whose terms or tags can change under you, and everything in it can be explained.
- **Not for production:** one pod, no replication, no backups. In AWS, `postgresql.enabled=false` and RDS takes over. A managed database gives backups, point-in-time recovery, patching and Multi-AZ failover, which you don't want to operate yourself for the one stateful component.

### 6. The smoke test is a `helm test` pod running the real demo
The pod runs inside the cluster and talks only to the Service. Passing requires all of these to work together:
- DNS and the Service;
- the REST API;
- the gRPC protocol to the worker;
- Postgres;
- a heartbeating activity;
- a durable timer;
- a signal;
- the saga's publish and notify.

It's the same command on kind, in CI and on EKS (`helm test conductor`). I checked it isn't vacuous by scaling the worker to zero: it fails, and its output shows the history stuck at `WorkflowTaskScheduled`.

### 7. One Service for REST and gRPC, and what that means for load balancing
A Kubernetes Service balances per TCP connection. A gRPC worker opens one long-lived HTTP/2 connection and sends every call over it, so each worker sticks to one engine node. For Conductor that's **correct**: any node can serve any task, and `LISTEN/NOTIFY` wakes polls across nodes (M6). The cost is that load spreads by worker, not by request. The standard fixes are client-side round-robin over a headless Service (gRPC's `round_robin` policy) or an L7 proxy (Envoy, a mesh). Listed in SPEC §10.

### 8. Terraform: community modules, three subnet tiers, and validate-only
- **Community modules (`terraform-aws-modules/vpc` and `/eks`):** EKS alone is IAM roles, OIDC, security groups, add-ons and node groups, hundreds of lines that these modules get right. Versions are pinned (`~> 6.9`, `~> 21.30`), and the provider lock file is committed so CI verifies the same provider binaries.
- **Three subnet tiers:** load balancers in public subnets; nodes in private subnets (no public IPs, outbound via NAT); RDS in database subnets with no internet route. The database's security group accepts 5432 only from the node security group.
- **Cost-conscious defaults:** one NAT gateway (an AZ outage cuts the others' outbound traffic; `single_nat_gateway=false` fixes it), `db.t4g.micro`, and Multi-AZ off but one flag away.
- **Safe defaults:** deletion protection on, with a final snapshot when the database is deleted; encrypted storage; immutable image tags, so a rollback really rolls back.
- **Validate-only:** `terraform validate` checks syntax, types, references and module inputs, offline. It can't catch what only AWS knows (quotas, an unsupported Kubernetes version, IAM permissions). Those surface only in `plan`/`apply`, which cost money and need approval.

### 9. Secrets: what's honest about this setup
The DB password is a `random_password`, so it sits in Terraform state and in the Helm release's Kubernetes Secret. `set_sensitive` only hides it from plan output. The mitigations used here are a state backend that is encrypted and access-controlled (the S3 template), and a chart that accepts `database.existingSecret`. The better design is listed in SPEC §10: an RDS-managed master password in Secrets Manager, synced into the cluster by External Secrets, or IAM database authentication with no password at all.

## Bugs and surprises caught along the way
- **Docker Desktop crashed because the disk filled up.** Creating the kind cluster and loading the images grew Docker's virtual disk until the host drive ran out of space. The Docker VM hit an I/O error (`fork/exec dockerd: input/output error`) and stopped. With the owner's approval: restarted Docker Desktop and pruned the build cache and the old cluster, which freed ~4 GB inside Docker's disk for reuse. Lessons:
  - Docker's disk only grows on Windows/macOS.
  - "The cluster lost its connection" can be a host problem, not your chart. Check the host first.
- **`pg_isready` printed "no attempt" forever.** The init container ran as UID 10001, which has no entry in the Postgres image's user list. libpq derives the default user name from the OS user, couldn't, and never tried to connect. Fix: pass `-U` explicitly. Running as non-root has knock-on effects inside the container.
- **`$$` disappeared in the test pod.** Kubernetes expands `$(VAR)` in `command`/`args` and treats `$$` as an escaped `$`, so the shell never saw its PID. The run id became `smoke-…-$`. Fix: a random number from `/dev/urandom`.
- **The smoke script was committed without its executable bit.** `git update-index --chmod=+x` on an untracked file does nothing (and I had silenced its error). Caught by checking `git ls-files -s` before CI ran it. Fixed in the CI commit.
- **I overwrote an existing `.dockerignore` without reading it.** The original was an allowlist, a better design than the denylist I wrote. Spotted it in `git status`, read the original, and rebuilt it as an allowlist extended for the source build.
- **An unchanged image tag doesn't roll pods.** `kind load` with the same `:dev` tag doesn't change the pod spec, so Kubernetes keeps the old pods. The script runs `rollout restart` after each install. On EKS, immutable ECR tags make this impossible to get wrong.
- **A comment that wasn't true.** A first draft passed `POD_NAME` to the engine "for logs and lease_owner". The engine doesn't read it (`lease_owner` is the worker's identity), so it was removed rather than left as a false claim.

## Mutation checks (break it, the test must fail)
| Broken on purpose | Test | Result |
|---|---|---|
| Worker scaled to zero | `helm test` | fails after its timeout; output shows history stuck at `WorkflowTaskScheduled` |
| `pg_isready` without `-U` (the real bug above) | install with `--wait` | fails: engine pods stuck in `Init`, install times out |
| `postgresql.enabled=false` with no `database.url` | `helm template` | fails with "database.url is required…" |

## Alternatives considered (summary)
| Decision | Chosen | Alternatives | Why not (here) |
|---|---|---|---|
| Engine image | multi-stage Dockerfile, layered jar | jar built on host; Jib; Buildpacks | depends on local `target/`; less explicit |
| Local Postgres in the chart | own StatefulSet | Bitnami chart, CloudNativePG operator | third-party dependency; an operator is overkill for a dev DB |
| Production DB | RDS | Postgres in the cluster (operator) | backups, PITR, failover you'd operate yourself |
| Migrations | Flyway on startup (advisory lock) | Helm pre-upgrade Job | extra moving part at this scale |
| Smoke test | `helm test` pod, real demo | port-forward + curl from the host; Kubernetes Job | doesn't test in-cluster networking; not tied to the release |
| Infrastructure code | Terraform + community modules | raw resources, eksctl, CDK, Pulumi | far more code; not declarative state; not the fixed stack |
| gRPC load balancing | one ClusterIP Service | headless Service + client round-robin, Envoy | correctness doesn't need it; documented as a limitation |

## Known gaps (deliberately deferred)
- No Kafka in the chart: the outbox relay is off on Kubernetes unless pointed at an external broker (MSK, Strimzi).
- No observability stack in the chart (Prometheus, Grafana, Jaeger). The pods carry `prometheus.io/*` annotations, and `engine.otlpTracingEndpoint` points them at any collector. On a real cluster you'd install the kube-prometheus-stack and an OTel Collector.
- No Ingress. The REST API is reached with `kubectl port-forward` or a LoadBalancer Service (`service.type`).
- No HorizontalPodAutoscaler. The right signal is the age of the oldest ready task (M7), which needs a custom-metrics adapter (or KEDA) rather than CPU.
- Terraform has never been planned or applied. Anything only AWS can check (quotas, the supported EKS version, IAM) is unverified.
- Images are built in CI but not pushed anywhere. Publishing them (GHCR or ECR) is a release-pipeline step.

## Interview questions

**1. Your liveness probe doesn't check the database. Isn't that hiding a broken node?**
No. It's separating two questions. Liveness answers "should Kubernetes restart this container?", and restarting only helps if the process itself is broken (deadlocked, out of memory, wedged). A database outage isn't fixed by restarting the app, and if every pod's liveness depended on the DB, a routine failover would restart the whole fleet at once, followed by a cold start of every node. Readiness answers "should this pod get traffic?", and that one *does* depend on the database, so a node that can't reach Postgres is taken out of the Service until it can. There's also a startup probe, so a slow first start with a big Flyway migration isn't killed for being "not live".

**2. How do you deploy a new engine version without failing in-flight work?**
Several layers. The Deployment uses `maxUnavailable: 0`, so a new pod must pass readiness before an old one goes away. When an old pod is deleted, endpoint removal and SIGTERM happen concurrently, so a 5-second `preStop` sleep keeps it serving while kube-proxy catches up. Then Spring's graceful shutdown drains in-flight requests. And Conductor itself tolerates a node disappearing: workers retry a report that fails with `UNAVAILABLE`, and the fencing token rejects duplicates. A task whose lease was held on the dying node is simply re-delivered when the lease expires. A PodDisruptionBudget applies the same protection to node drains.

**3. You run three engine replicas behind a Service. Is the gRPC traffic balanced?**
Not per request. A ClusterIP Service balances TCP connections, and a gRPC client multiplexes all its calls over one long-lived HTTP/2 connection, so each worker sticks to one engine pod. For Conductor that's still correct, because any node can serve any task and `LISTEN/NOTIFY` wakes a poll on one node when work commits on another. But load spreads by worker, not by call. If it mattered, I'd use a headless Service so DNS returns every pod IP, with gRPC's client-side `round_robin` policy, or put an L7 proxy like Envoy in front. It's in the known-limitations table.

**4. Two engine pods start at the same moment and both run Flyway. What happens?**
Flyway takes a Postgres advisory lock before migrating. The first pod gets it and applies the pending migrations in one go, while the second blocks on the lock. When it gets the lock, it sees the schema history table is current and does nothing. So concurrent startup is safe. Two caveats: a long migration delays every pod's readiness (the startup probe allows 2 minutes), and the app's DB user needs DDL rights. At larger scale I'd move migrations into a Helm pre-upgrade Job running with a separate privileged user, so the app runs with DML-only rights.

**5. Where does the database password live in your AWS setup, and what would you change for production?**
Terraform generates it with `random_password`, and it goes to RDS and, via `set_sensitive`, into the Helm release, which stores it in a Kubernetes Secret. So it's in three places: Terraform state, the release Secret, and the pod environment. `set_sensitive` only hides it from plan output. The state is meant to live in an encrypted, access-controlled S3 bucket, and the chart supports `existingSecret`. For production I'd let RDS manage the master password in Secrets Manager (it can rotate it) and sync it into the cluster with External Secrets, so Terraform never holds it. Or I'd use IAM database authentication so the pods get short-lived tokens from their IAM role and there's no static password at all.

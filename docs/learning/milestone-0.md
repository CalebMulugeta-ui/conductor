# Milestone 0: Scaffold

## What was built
- **Maven multi-module build** with the Maven Wrapper (`mvnw` / `mvnw.cmd`, pinned to Maven 3.9.12):
  - `conductor-core`: pure domain module with **zero** compile dependencies.
  - `conductor-proto`: protobuf/gRPC code generation, with a first `Payload` message.
  - `conductor-server`: Spring Boot 3.5.16 app with virtual threads, JDBC, Flyway, Postgres driver, actuator.
  - `conductor-testkit`: placeholder for the Java test worker (filled in during M2).
- **Tests (9 total, all passing):**
  - `CoreHasNoFrameworkDependenciesTest` fails the build if Spring, JDBC, gRPC or protobuf ever lands on core's classpath.
  - `PayloadCodegenTest` proves protoc runs inside the build and the generated code round-trips on the wire.
  - `ApplicationStartupIT` boots the real app against a real **Postgres 17 container** (Testcontainers) and checks health, the DB version and that Flyway ran.
  - `TestkitClasspathTest` checks that the testkit can see the generated protocol classes.
- **Docker Compose** (`deploy/docker-compose.yml`): Postgres 17 with a healthcheck and a named volume, on host port **5433**.
- **GitHub Actions** (`.github/workflows/ci.yml`): `./mvnw verify` on push and PR, Maven cache, test reports uploaded on failure.
- **Repo hygiene**: `.gitignore`, `.editorconfig`, `.gitattributes` (LF line endings), README skeleton.

Manually verified: the packaged jar starts against the Compose Postgres in about 4s, and `/actuator/health` and `/actuator/health/readiness` both return `UP`.

## Design choices, and why

### Maven Wrapper instead of the system Maven
The wrapper pins the exact Maven version in the repo (`.mvn/wrapper/maven-wrapper.properties`). Your laptop, CI and a reviewer cloning the repo all build with identical tooling. This is the "works on my machine" problem solved at the build-tool level.

### Inherit `spring-boot-starter-parent`
It gives us a **curated, tested-together set of library versions**: Testcontainers 1.21.4, Flyway 11.7.2, the Postgres driver 42.7.10, JUnit, AssertJ, Awaitility. The alternative is choosing each version yourself and debugging the incompatibilities. gRPC and protobuf aren't managed by Boot, so we import their BOMs (Bills of Materials) and pin them in one place.

*Alternative:* import `spring-boot-dependencies` as a BOM instead of using it as a parent. That's needed when your project already has a corporate parent POM. We don't have one, so the parent is simpler and also brings plugin defaults.

### Spring Boot 3.5.16, not 4.x
You fixed the stack at Boot 3, and 3.5.x is the latest line in it. Worth knowing for interviews: Boot 4.x exists (Spring Framework 7, Jakarta EE 11). Moving to it later would mostly mean updating dependency coordinates.

### A test that enforces architecture (`CoreHasNoFrameworkDependenciesTest`)
Rules like "the domain must not depend on the framework" decay unless something enforces them. The test tries to load `ApplicationContext`, `org.postgresql.Driver`, `io.grpc.Channel` and `com.google.protobuf.Message` from core's classpath, and fails if any of them succeed. It's the cheap version of ArchUnit. **Why core must stay pure:** the workflow state machine is the most correctness-critical code in the system. Without Spring or a DB it can be tested exhaustively in milliseconds, and it can't accidentally do I/O.

### Generated code built by a Maven plugin, not checked in
`protobuf-maven-plugin` downloads the right `protoc` and `protoc-gen-grpc-java` binaries for the current OS (Windows locally, Linux in CI) into `~/.m2`. Nothing gets installed system-wide, and the generated code can never drift from the `.proto` files, because it's regenerated on every build. The proto package is versioned (`conductor.v1`) so breaking changes can go in `v2` while old workers keep running.

### Unit tests and integration tests split (`*Test` vs `*IT`)
Surefire runs `*Test` in the `test` phase; Failsafe runs `*IT` in the `integration-test`/`verify` phases. `mvnw test` stays fast and Docker-free for tight TDD loops, and `mvnw verify` runs everything. Failsafe also runs after `package`, so integration tests exercise the real built artifact.

### Testcontainers with `@ServiceConnection` instead of H2 or a shared dev DB
- **H2** would test the wrong database. The engine depends on Postgres row locks, `FOR UPDATE SKIP LOCKED` and `jsonb`, which H2 either lacks or emulates differently.
- **A shared dev database** makes tests order-dependent and flaky, and needs manual setup.
- `@ServiceConnection` (Boot 3.1+) wires the container's URL and credentials into the DataSource and Flyway automatically. Spring's test-context cache reuses one context, and so one container, across test classes with the same configuration, so container startup is paid once per JVM.

### Host port 5433 for Compose Postgres
Your machine already runs a native Windows Postgres service on 5432. Rather than stopping it (it isn't ours to touch) or failing with a confusing port-in-use error, Compose maps to 5433 (overridable with `CONDUCTOR_DB_PORT`). The app's datasource URL defaults to 5433 and reads `CONDUCTOR_DB_URL` and friends from the environment, so deployments override it without code changes. That's the 12-factor "config in the environment" principle.

### Compose healthcheck
"Container started" doesn't mean "Postgres accepts connections". The `pg_isready` healthcheck lets `docker compose up --wait`, and later dependent services, wait for real readiness.

### CI details
- `concurrency` with `cancel-in-progress` cancels stale runs when you push again quickly.
- `permissions: contents: read` gives least privilege. A compromised action can't push to your repo.
- `mvnw` committed with the executable bit (`git update-index --chmod=+x`). Windows doesn't track that bit, so without it CI fails with "permission denied".
- Test reports are uploaded only on failure, so you can debug a red build without re-running it.

### Something I tried and removed
I first turned on Maven Enforcer's `dependencyConvergence` rule, which fails the build if two transitive paths pull different versions of the same library. It immediately flagged gRPC's own tree: `grpc-api` and Guava want different patch versions of `error_prone_annotations`, an annotations-only jar. Pinning every such conflict is ongoing busywork with almost no safety gain, so I kept only the Java ≥21 and Maven ≥3.9 checks. *Interview angle:* it's a trade-off between strictness and maintenance cost. In a large organization with many internal libraries, convergence enforcement earns its keep.

## Alternatives considered (summary)
| Decision | Chosen | Alternative | Why not |
|---|---|---|---|
| Build tool | Maven (fixed by stack) | Gradle | n/a (fixed); Maven's declarative POMs are also easier to review |
| Test DB | Testcontainers Postgres | H2 / shared DB | Wrong semantics / flaky |
| Proto codegen | Plugin at build time | Checked-in generated code | Drift and noisy diffs |
| Version management | Boot parent + gRPC BOM | Hand-pinned versions | Incompatibility debugging |
| Local DB port | 5433 | Stop the native Postgres | Not ours to touch |

## Interview questions

**1. Why split the project into modules instead of one Spring Boot app?**
The split reflects dependency rules. `core` holds the workflow state machine and must be framework-free, and a separate module lets the build (plus a test) *enforce* that instead of relying on discipline. `proto` holds generated code shared by the server and the test worker. I deliberately stopped at four: splitting persistence into its own module would add wiring without adding isolation at this size.

**2. Why use Testcontainers instead of H2 for integration tests?**
H2 is a different database. My engine's correctness argument relies on Postgres-specific behavior: row-level locks, `FOR UPDATE SKIP LOCKED` for a concurrent work queue, and `jsonb`. A test that passes on H2 says nothing about production. Testcontainers starts the same `postgres:17-alpine` image that I run locally and that matches RDS in production. The cost is about 10 to 20 seconds of container startup per test JVM, and Spring's context caching amortizes that.

**3. What's the difference between Surefire and Failsafe, and why use both?**
Surefire runs unit tests in the `test` phase and fails the build immediately. Failsafe runs integration tests in the `integration-test` phase, *after* packaging, and only fails the build in the `verify` phase, so post-integration cleanup still runs. Splitting them by naming convention (`*Test` vs `*IT`) keeps `mvn test` fast and Docker-free for the TDD inner loop, while CI runs `mvn verify` for everything.

**4. Why enable virtual threads at the scaffold stage, before there's any real load?**
It's a foundational choice that shapes how all later code is written. The worker protocol uses long polling: a worker's poll request blocks up to 30 seconds waiting for a task. With platform threads, each blocked poll ties up an OS thread (around 1MB of stack), so thousands of idle workers would exhaust the server. Virtual threads park cheaply, so I can write simple blocking code and still handle thousands of concurrent polls, without switching to a reactive programming model. Turning it on from day one means every test runs under the same threading model as production. The one caveat I have to watch: on JDK 21, `synchronized` blocks around I/O pin the carrier thread, so I use `ReentrantLock` instead.

**5. A test passes on your Windows machine but fails in Linux CI. What are the likely causes in a project like this?**
Line endings: CRLF vs LF breaks shell scripts and text comparisons, which I prevent with `.gitattributes` forcing LF. The executable bit: Windows doesn't track it, so `mvnw` needs `git update-index --chmod=+x`. Case-sensitive paths: Windows ignores case, Linux doesn't. Timing: CI runners are slower, which exposes race conditions, which is why I use Awaitility instead of `Thread.sleep`. Port conflicts or environment-specific configuration, which is why configuration comes from environment variables with sensible defaults.

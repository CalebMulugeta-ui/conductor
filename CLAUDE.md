# CLAUDE.md

Conductor is a durable workflow engine for AI agents (a small Temporal). **SPEC.md is the source of truth** for architecture, data model and milestone acceptance criteria. Read it before starting any milestone, and update it in the same commit when the design changes.

The owner is a CS student who must understand and defend every design decision in interviews. **Explain the reasoning as you work**: why this approach, what the alternatives were, and what the trade-off costs.

## Process rules (non-negotiable)
1. **One milestone at a time.** Do not start milestone N+1 until the owner approves milestone N.
2. **Test-driven.** Write the failing test first, make it pass, then refactor. A milestone is done only when `.\mvnw.cmd verify` (and `pytest` for the SDK) passes.
3. **Small commits** with Conventional Commit messages (`feat(server): …`, `test(core): …`, `fix:`, `docs:`, `build:`, `ci:`). One logical change per commit.
4. **At the end of each milestone,** write `docs/learning/milestone-N.md`: what was built, why each design choice was made, alternatives considered, and 5 interview questions with answers. Then **stop for review**.
5. **Ask before** installing anything system-wide, or anything that costs money (cloud resources, paid APIs, the real LLM calls in the demo).
6. **Never run `terraform plan` or `terraform apply`** without explicit approval. `terraform fmt` and `validate` are fine.
7. Keep README/SPEC claims honest. Performance numbers come only from measurements recorded in `docs/benchmarks.md`.

## Stack (fixed: do not substitute)
Java 21 (virtual threads) · Spring Boot 3.5.x · Maven multi-module (wrapper) · PostgreSQL 17 + Flyway · plain JDBC via `JdbcClient` (no JPA) · gRPC + protobuf (workers) · REST (public API) · Kafka (M6) · JUnit 5 + AssertJ + Testcontainers + Awaitility · Docker Compose · Python 3.11 SDK · OpenTelemetry, Micrometer/Prometheus, Grafana · Helm on kind · Terraform (AWS EKS + RDS) · GitHub Actions.

## Layout
```
conductor-core/      pure domain: events, commands, WorkflowState reducer, retry policy (NO Spring, NO I/O)
conductor-proto/     .proto files + generated Java stubs
conductor-server/    Spring Boot app: REST, gRPC, JDBC repositories, Flyway, scanners
conductor-testkit/   minimal Java worker SDK for integration and fault-injection tests
sdk-python/          Python SDK (pyproject, pytest)
deploy/              docker-compose, Dockerfiles, helm/, terraform/
docs/learning/       per-milestone learning notes
```
Base Java package: `dev.conductor` (`dev.conductor.core`, `dev.conductor.server`, …).

## Commands (Windows PowerShell; the owner's environment)
```powershell
docker compose -f deploy/docker-compose.yml up -d   # local Postgres (and later Kafka, observability)
.\mvnw.cmd verify                                   # build + all tests (needs Docker running for Testcontainers)
.\mvnw.cmd -pl conductor-core test                  # fast unit tests only
.\mvnw.cmd -pl conductor-server spring-boot:run     # run the engine locally
cd sdk-python; .\.venv\Scripts\Activate.ps1; pytest # Python SDK tests (venv is project-local)
```
Use the Maven wrapper, never a system Maven. Python dependencies go in `sdk-python/.venv`, never the global interpreter.

## Code conventions
- Java records for events, commands and DTOs. Sealed interfaces for closed hierarchies (`sealed interface HistoryEvent permits …`), with exhaustive `switch` pattern matching in the reducer.
- `conductor-core` must not depend on Spring, JDBC or gRPC. If core needs a dependency, stop and reconsider.
- **Every workflow state transition is one DB transaction** that locks the execution row (`SELECT … FOR UPDATE`) first. Never append events outside that pattern.
- Use DB time (`now()`) for leases, timers and timeouts, never `Instant.now()` in persistence logic. In core, inject `java.time.Clock` so tests control time.
- No `synchronized` around blocking I/O (it pins virtual threads on JDK 21). Use `ReentrantLock`.
- SQL lives in repository classes as text blocks. Schema changes only via new Flyway migrations (`V{n}__description.sql`). Never edit an applied migration.
- Constructor injection only. No field `@Autowired`.
- Errors: REST → `ProblemDetail` (RFC 9457); gRPC → proper status codes (`FAILED_PRECONDITION` for stale leases).

## Testing rules
- Unit tests: `*Test.java` (Surefire). Integration tests: `*IT.java` (Failsafe), run in `verify`.
- Integration tests use **real Postgres via Testcontainers** (one shared singleton container per JVM). Never mock the database or swap in H2: the correctness argument depends on real Postgres locking semantics.
- **No `Thread.sleep` in tests.** Use Awaitility for async conditions and an injectable `Clock` / short configurable timeouts for time-based behavior.
- Test names describe behavior: `staleLeaseTokenIsRejectedOnCompletion()`.
- **Test class names must not start with `Test`.** Surefire's default includes `**/Test*.java`, so a class like `TestkitFooIT` would also run in the fast unit phase.
- `Thread.sleep` is allowed only for a deliberate, commented pause that sets up a scenario (e.g. letting a poll reach its wait), never to wait for a condition.
- Concurrency and crash tests must assert invariants (exactly one completion, contiguous seqs), not just "no exception".
- For a test that claims to verify a safety mechanism (locks, fencing, wake-ups, shutdown), remove the mechanism once and confirm the test fails, then restore it from git. A test that passes either way proves nothing.
- A flaky test is a bug: fix the cause, don't add retries.

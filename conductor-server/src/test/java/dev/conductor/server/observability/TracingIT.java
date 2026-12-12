package dev.conductor.server.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.WorkflowStatus;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.proto.v1.RetryPolicy;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.grpc.GrpcServer;
import dev.conductor.server.workflow.WorkflowService;
import dev.conductor.testkit.TestWorker;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * SPEC §8 / M7: one trace spans a workflow's start, every activity attempt and its completion, across the
 * engine and a worker process, joined through the trace context stored in history.
 *
 * <p>The engine exports to an in-memory exporter (a {@code SpanExporter} bean, which Boot wires into its
 * OpenTelemetry SDK). The testkit worker has its own SDK and exporter, as a separate service would. Own
 * database, so no other cached context's scanner does part of this workflow (and exports its spans
 * elsewhere).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "management.tracing.sampling.probability=1.0",
        "conductor.poll.long-poll-timeout=3s",
        "conductor.poll.recheck-interval=1s",
        "conductor.reaper.interval=50ms",
        "conductor.timers.interval=50ms"})
@AutoConfigureObservability
// Closed after the class: no other test can reuse this context (its own database and observability
// settings), and a cached context keeps its connection pool open until the JVM exits. Three of them held
// ~33 of Postgres's 100 connections and starved MultiNodeIT's engine JVMs on CI.
@DirtiesContext
class TracingIT {

    private static final AttributeKey<String> EVENTS = AttributeKey.stringKey("conductor.events");
    private static final AttributeKey<Long> ATTEMPT = AttributeKey.longKey("conductor.attempt");

    @DynamicPropertySource
    static void ownDatabase(DynamicPropertyRegistry registry) {
        var container = PostgresTestcontainer.startedInstance();
        registry.add("spring.datasource.url", () -> PostgresTestcontainer.jdbcUrlForDatabase("tracing_it"));
        registry.add("spring.datasource.username", container::getUsername);
        registry.add("spring.datasource.password", container::getPassword);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class EngineSpans {
        @Bean
        InMemorySpanExporter engineSpanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    @Autowired
    InMemorySpanExporter engineSpans;

    @Autowired
    SdkTracerProvider engineTracerProvider;

    @Autowired
    GrpcServer grpcServer;

    @Autowired
    WorkflowService workflows;

    @Autowired
    TestRestTemplate http;

    private final InMemorySpanExporter workerSpans = InMemorySpanExporter.create();
    private final AtomicInteger flakyCalls = new AtomicInteger();
    private final String suffix = UUID.randomUUID().toString().substring(0, 8);
    private final String queue = "tracing-" + suffix;
    private OpenTelemetrySdk workerOtel;
    private TestWorker worker;

    @BeforeEach
    void startWorker() {
        workerOtel = OpenTelemetrySdk.builder()
                .setTracerProvider(SdkTracerProvider.builder()
                        .setResource(Resource.create(Attributes.of(AttributeKey.stringKey("service.name"), "test-worker")))
                        .addSpanProcessor(SimpleSpanProcessor.create(workerSpans))
                        .build())
                .build();
        ActivityOptions fastRetry = ActivityOptions.newBuilder().setRetryPolicy(RetryPolicy.newBuilder()
                .setInitialInterval(com.google.protobuf.Duration.newBuilder().setNanos(100_000_000))
                .setBackoffCoefficient(2.0).setMaximumAttempts(3)).build();
        worker = new TestWorker("localhost", grpcServer.port(), queue)
                .withOpenTelemetry(workerOtel)
                .registerWorkflow("Traced", (ctx, input) -> {
                    String draft = ctx.executeActivity("draft", input, fastRetry);
                    return ctx.executeActivity("publish", draft);
                })
                .registerActivity("draft", (ctx, input) -> {
                    if (flakyCalls.incrementAndGet() == 1) {
                        throw new IllegalStateException("LLM overloaded"); // attempt 1 fails, attempt 2 succeeds
                    }
                    return "\"draft\"";
                })
                .registerActivity("publish", (ctx, input) -> "\"published\"")
                .start();
    }

    @AfterEach
    void stop() {
        worker.close();
        workerOtel.close();
    }

    @Test
    void oneTraceSpansTheStartEveryActivityAttemptAndTheCompletionAcrossProcesses() {
        // The client is traced too: its trace id must be the workflow's trace id end to end.
        String traceId = randomHex(16);
        String clientSpanId = randomHex(8);
        String workflowId = "wf-" + suffix;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("traceparent", "00-" + traceId + "-" + clientSpanId + "-01");
        var response = http.postForEntity("/api/v1/workflows", new HttpEntity<>("""
                {"workflowId": "%s", "workflowType": "Traced", "taskQueue": "%s", "input": {"topic": "agents"}}
                """.formatted(workflowId, queue), headers), String.class);
        assertThat(response.getStatusCode().is2xxSuccessful()).as("start: %s", response).isTrue();

        await().atMost(Duration.ofSeconds(20)).until(() -> workflows.get(workflowId).status() == WorkflowStatus.COMPLETED);
        engineTracerProvider.forceFlush().join(10, TimeUnit.SECONDS);

        List<SpanData> engine = inTrace(engineSpans.getFinishedSpanItems(), traceId);
        List<SpanData> fromWorker = inTrace(workerSpans.getFinishedSpanItems(), traceId);

        SpanData start = single(engine, "start Traced");
        // Every other step hangs off the start span: worker tasks and engine transitions alike.
        List<SpanData> draftAttempts = named(fromWorker, "activity draft");
        assertThat(draftAttempts).as("both attempts of the flaky activity, in the workflow's trace")
                .extracting(s -> s.getAttributes().get(ATTEMPT)).containsExactlyInAnyOrder(1L, 2L);
        assertThat(draftAttempts).filteredOn(s -> s.getAttributes().get(ATTEMPT) == 1L)
                .extracting(s -> s.getStatus().getStatusCode()).containsExactly(StatusCode.ERROR);
        assertThat(named(fromWorker, "activity publish")).hasSize(1);
        assertThat(named(fromWorker, "workflow Traced")).as("one span per workflow task").hasSize(3);
        assertThat(fromWorker).allSatisfy(s -> assertThat(s.getParentSpanId()).isEqualTo(start.getSpanId()));

        SpanData completion = engine.stream()
                .filter(s -> String.valueOf(s.getAttributes().get(EVENTS)).contains("WorkflowExecutionCompleted"))
                .findFirst().orElseThrow(() -> new AssertionError("no engine span for the completion in " + names(engine)));
        assertThat(completion.getName()).isEqualTo("WorkflowExecutionCompleted");
        assertThat(completion.getParentSpanId()).isEqualTo(start.getSpanId());
    }

    // ---------- helpers ----------

    private static List<SpanData> inTrace(List<SpanData> spans, String traceId) {
        return spans.stream().filter(s -> s.getTraceId().equals(traceId)).toList();
    }

    private static List<SpanData> named(List<SpanData> spans, String name) {
        return spans.stream().filter(s -> s.getName().equals(name)).toList();
    }

    private static SpanData single(List<SpanData> spans, String name) {
        List<SpanData> found = named(spans, name);
        assertThat(found).as("span '%s' among %s", name, names(spans)).hasSize(1);
        return found.getFirst();
    }

    private static List<String> names(List<SpanData> spans) {
        return spans.stream().map(SpanData::getName).toList();
    }

    private static String randomHex(int bytes) {
        byte[] b = new byte[bytes];
        ThreadLocalRandom.current().nextBytes(b);
        return HexFormat.of().formatHex(b);
    }
}

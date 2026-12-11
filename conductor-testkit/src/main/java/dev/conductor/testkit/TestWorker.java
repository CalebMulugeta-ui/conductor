package dev.conductor.testkit;

import dev.conductor.proto.v1.CompleteActivityTaskRequest;
import dev.conductor.proto.v1.CompleteWorkflowTaskRequest;
import dev.conductor.proto.v1.FailActivityTaskRequest;
import dev.conductor.proto.v1.FailWorkflowTaskRequest;
import dev.conductor.proto.v1.Failure;
import dev.conductor.proto.v1.PollActivityTaskRequest;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.PollWorkflowTaskRequest;
import dev.conductor.proto.v1.PollWorkflowTaskResponse;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * A minimal worker for tests: long-polls one task queue for workflow and activity tasks and runs the
 * registered code. Each poller is a virtual thread.
 *
 * <p>Each task runs in a span parented to the workflow's trace context, which the engine sends with every
 * task (SPEC §8). The worker uses whatever {@link OpenTelemetry} it is given; by default a no-op.
 */
public final class TestWorker implements AutoCloseable {

    /** How long to keep retrying a Complete/Fail report while the engine is unreachable. */
    private static final Duration REPORT_RETRY_WINDOW = Duration.ofSeconds(30);
    private static final Duration REPORT_DEADLINE = Duration.ofSeconds(10);

    private final ManagedChannel channel;
    private final WorkerServiceGrpc.WorkerServiceBlockingStub stub;
    private final String taskQueue;
    private final String identity;
    private final Map<String, WorkflowFunction> workflows = new ConcurrentHashMap<>();
    private final Map<String, ActivityFunction> activities = new ConcurrentHashMap<>();
    private final ExecutorService pollers = Executors.newVirtualThreadPerTaskExecutor();
    private final Duration pollDeadline;
    private volatile boolean running;
    private volatile boolean crashed;
    private volatile FaultInjector faults = FaultInjector.NONE;
    private volatile OpenTelemetry openTelemetry = OpenTelemetry.noop();

    /** Reads propagation headers from the task's trace_context map. */
    private static final TextMapGetter<Map<String, String>> MAP_GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            return carrier.keySet();
        }

        @Override
        public String get(Map<String, String> carrier, String key) {
            return carrier == null ? null : carrier.get(key);
        }
    };

    public TestWorker(String host, int port, String taskQueue) {
        this(host, port, taskQueue, Duration.ofSeconds(60));
    }

    /** @param pollDeadline client-side deadline per poll; must exceed the server's long-poll timeout */
    public TestWorker(String host, int port, String taskQueue, Duration pollDeadline) {
        this.channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        this.stub = WorkerServiceGrpc.newBlockingStub(channel);
        this.taskQueue = taskQueue;
        this.identity = "testkit-" + UUID.randomUUID().toString().substring(0, 8);
        this.pollDeadline = pollDeadline;
    }

    public TestWorker registerWorkflow(String workflowType, WorkflowFunction function) {
        workflows.put(workflowType, function);
        return this;
    }

    public TestWorker registerActivity(String activityType, ActivityFunction function) {
        activities.put(activityType, function);
        return this;
    }

    /** Lets a test kill this worker at chosen points (M3 fault injection). Set before {@link #start}. */
    public TestWorker withFaultInjector(FaultInjector faults) {
        this.faults = faults;
        return this;
    }

    /** Exports a span per workflow task and per activity attempt through this SDK. Set before {@link #start}. */
    public TestWorker withOpenTelemetry(OpenTelemetry openTelemetry) {
        this.openTelemetry = openTelemetry;
        return this;
    }

    /** True once the fault injector has killed this worker. */
    public boolean crashed() {
        return crashed;
    }

    public TestWorker start() {
        return start(1, 2);
    }

    public TestWorker start(int workflowPollers, int activityPollers) {
        running = true;
        for (int i = 0; i < workflowPollers; i++) {
            pollers.submit(this::workflowLoop);
        }
        for (int i = 0; i < activityPollers; i++) {
            pollers.submit(this::activityLoop);
        }
        return this;
    }

    /** Stops polling and drops the connection immediately, like a crashed process would. */
    @Override
    public void close() {
        running = false;
        channel.shutdownNow();
        pollers.shutdownNow();
        try {
            pollers.awaitTermination(10, TimeUnit.SECONDS);
            channel.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ---------- workflow tasks ----------

    private void workflowLoop() {
        while (running) {
            try {
                PollWorkflowTaskResponse task = stubWithDeadline().pollWorkflowTask(PollWorkflowTaskRequest.newBuilder()
                        .setTaskQueue(taskQueue).setWorkerIdentity(identity).build());
                if (!task.getTaskToken().isEmpty()) {
                    handleWorkflowTask(task);
                }
            } catch (StatusRuntimeException e) {
                if (!running) {
                    return;
                }
                pauseAfterError(e);
            }
        }
    }

    private void handleWorkflowTask(PollWorkflowTaskResponse task) {
        Span span = startTaskSpan("workflow " + task.getWorkflowType(), task.getTraceContextMap(), task.getWorkflowId());
        try (Scope ignored = span.makeCurrent()) {
            runWorkflowTask(task, span);
        } catch (RuntimeException | Error e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }

    private void runWorkflowTask(PollWorkflowTaskResponse task, Span span) {
        maybeCrash(new FaultSite(FaultPoint.WORKFLOW_TASK_RECEIVED, task.getWorkflowId(), null, 0));
        WorkflowFunction function = workflows.get(task.getWorkflowType());
        if (function == null) {
            report(s -> s.failWorkflowTask(FailWorkflowTaskRequest.newBuilder().setTaskToken(task.getTaskToken())
                    .setFailure(failure("UnknownWorkflowType", task.getWorkflowType(), false)).build()));
            return;
        }
        WorkflowTaskResult result = WorkflowReplayer.replay(function, task.getWorkflowId(), task.getHistoryList());
        if (result.failure() != null) {
            span.setStatus(StatusCode.ERROR, result.failure().getMessage());
            report(s -> s.failWorkflowTask(FailWorkflowTaskRequest.newBuilder().setTaskToken(task.getTaskToken())
                    .setFailure(result.failure()).build()));
            return;
        }
        report(s -> s.completeWorkflowTask(CompleteWorkflowTaskRequest.newBuilder()
                .setTaskToken(task.getTaskToken()).addAllCommands(result.commands()).build()));
    }

    // ---------- activity tasks ----------

    private void activityLoop() {
        while (running) {
            try {
                PollActivityTaskResponse task = stubWithDeadline().pollActivityTask(PollActivityTaskRequest.newBuilder()
                        .setTaskQueue(taskQueue).setWorkerIdentity(identity).build());
                if (!task.getTaskToken().isEmpty()) {
                    handleActivityTask(task);
                }
            } catch (StatusRuntimeException e) {
                if (!running) {
                    return;
                }
                pauseAfterError(e);
            }
        }
    }

    private void handleActivityTask(PollActivityTaskResponse task) {
        Span span = startTaskSpan("activity " + task.getActivityType(), task.getTraceContextMap(), task.getWorkflowId());
        span.setAttribute("conductor.attempt", task.getAttempt());
        try (Scope ignored = span.makeCurrent()) {
            runActivityTask(task, span);
        } catch (RuntimeException | Error e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }

    private void runActivityTask(PollActivityTaskResponse task, Span span) {
        ActivityFunction function = activities.get(task.getActivityType());
        String input = task.getInput().getData().isEmpty() ? null : task.getInput().getData().toString(StandardCharsets.UTF_8);
        String details = task.getHeartbeatDetails().getData().isEmpty()
                ? null : task.getHeartbeatDetails().getData().toString(StandardCharsets.UTF_8);
        maybeCrash(new FaultSite(FaultPoint.ACTIVITY_RECEIVED, task.getWorkflowId(), task.getActivityType(),
                task.getAttempt()));
        try {
            if (function == null) {
                throw new NonRetryableException("no activity registered for type " + task.getActivityType());
            }
            ActivityContext ctx = new ActivityContext(stub, task.getTaskToken(), task.getWorkflowId(),
                    task.getAttempt(), task.getIdempotencyKey(), details);
            String result = function.execute(ctx, input);
            maybeCrash(new FaultSite(FaultPoint.ACTIVITY_EXECUTED, task.getWorkflowId(), task.getActivityType(),
                    task.getAttempt()));
            CompleteActivityTaskRequest.Builder complete = CompleteActivityTaskRequest.newBuilder()
                    .setTaskToken(task.getTaskToken());
            if (result != null) {
                complete.setResult(WorkflowContext.payload(result));
            }
            report(s -> s.completeActivityTask(complete.build()));
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.FAILED_PRECONDITION) {
                throw e; // lost lease (FAILED_PRECONDITION) is expected after a timeout; anything else isn't
            }
        } catch (Exception e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR, String.valueOf(e.getMessage()));
            boolean nonRetryable = e instanceof NonRetryableException;
            String type = e instanceof NonRetryableException n ? n.failureType() : e.getClass().getSimpleName();
            try {
                report(s -> s.failActivityTask(FailActivityTaskRequest.newBuilder().setTaskToken(task.getTaskToken())
                        .setFailure(failure(type, String.valueOf(e.getMessage()), nonRetryable))
                        .build()));
            } catch (StatusRuntimeException reportError) {
                if (reportError.getStatus().getCode() != Status.Code.FAILED_PRECONDITION) {
                    throw reportError;
                }
            }
        }
    }

    // ---------- helpers ----------

    /**
     * A span for one task, parented to the workflow's trace. The engine writes W3C trace context, so it is
     * read with the W3C propagator explicitly rather than whatever propagators the host app configured.
     */
    private Span startTaskSpan(String name, Map<String, String> traceContext, String workflowId) {
        Context parent = W3CTraceContextPropagator.getInstance().extract(Context.root(), traceContext, MAP_GETTER);
        return openTelemetry.getTracer("dev.conductor.testkit")
                .spanBuilder(name)
                .setParent(parent)
                .setSpanKind(SpanKind.CONSUMER)
                .setAttribute("conductor.workflow_id", workflowId)
                .startSpan();
    }

    private WorkerServiceGrpc.WorkerServiceBlockingStub stubWithDeadline() {
        return stub.withDeadlineAfter(pollDeadline.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Sends a Complete/Fail report, retrying while the engine is UNAVAILABLE (e.g. restarting). Retrying
     * is safe because reports are fenced: if an earlier try committed before the connection dropped, the
     * retry is rejected with FAILED_PRECONDITION instead of being applied twice.
     */
    private <T> T report(Function<WorkerServiceGrpc.WorkerServiceBlockingStub, T> call) {
        long giveUpAt = System.nanoTime() + REPORT_RETRY_WINDOW.toNanos();
        while (true) {
            try {
                return call.apply(stub.withDeadlineAfter(REPORT_DEADLINE.toMillis(), TimeUnit.MILLISECONDS));
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.UNAVAILABLE || !running || System.nanoTime() > giveUpAt) {
                    throw e;
                }
                pauseAfterError(e);
            }
        }
    }

    static Failure failure(String type, String message, boolean nonRetryable) {
        return Failure.newBuilder().setType(type).setMessage(message).setNonRetryable(nonRetryable).build();
    }

    /**
     * Dies like a killed process: drops the connection and stops every poller without reporting anything,
     * leaving its leases to expire. Doesn't wait for the other pollers (this runs on one of them).
     */
    private void maybeCrash(FaultSite site) {
        if (faults.shouldCrash(site)) {
            crashed = true;
            running = false;
            channel.shutdownNow();
            pollers.shutdownNow();
            throw new SimulatedCrash();
        }
    }

    /**
     * Library code (not a test), so a short pause before retrying a failed call is fine. UNAVAILABLE
     * usually means the engine restarted: reset gRPC's reconnect backoff (which grows to minutes) so the
     * worker reconnects as soon as the engine is back.
     */
    private void pauseAfterError(StatusRuntimeException e) {
        if (e.getStatus().getCode() == Status.Code.UNAVAILABLE) {
            channel.resetConnectBackoff();
        }
        try {
            Thread.sleep(100);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}

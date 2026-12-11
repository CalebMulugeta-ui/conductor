package dev.conductor.server.grpc;

import dev.conductor.core.command.Command;
import dev.conductor.proto.v1.CompleteActivityTaskRequest;
import dev.conductor.proto.v1.CompleteActivityTaskResponse;
import dev.conductor.proto.v1.CompleteWorkflowTaskRequest;
import dev.conductor.proto.v1.CompleteWorkflowTaskResponse;
import dev.conductor.proto.v1.FailActivityTaskRequest;
import dev.conductor.proto.v1.FailActivityTaskResponse;
import dev.conductor.proto.v1.FailWorkflowTaskRequest;
import dev.conductor.proto.v1.FailWorkflowTaskResponse;
import dev.conductor.proto.v1.PollActivityTaskRequest;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.PollWorkflowTaskRequest;
import dev.conductor.proto.v1.PollWorkflowTaskResponse;
import dev.conductor.proto.v1.RecordActivityHeartbeatRequest;
import dev.conductor.proto.v1.RecordActivityHeartbeatResponse;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.persistence.TaskRow;
import dev.conductor.server.worker.InvalidCommandException;
import dev.conductor.server.worker.StaleLeaseException;
import dev.conductor.server.worker.TaskNotFoundException;
import dev.conductor.server.worker.WorkerTaskService;
import dev.conductor.server.workflow.WorkflowNotFoundException;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** gRPC adapter: decode/validate, delegate to WorkerTaskService, map exceptions to status codes. */
@Component
class WorkerGrpcService extends WorkerServiceGrpc.WorkerServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(WorkerGrpcService.class);

    /** Return from a long poll this long before the client's deadline, so the empty response arrives in time. */
    private static final Duration DEADLINE_MARGIN = Duration.ofMillis(500);

    private final WorkerTaskService service;
    private final ProtoMapper mapper;
    private final ConductorProperties properties;

    WorkerGrpcService(WorkerTaskService service, ProtoMapper mapper, ConductorProperties properties) {
        this.service = service;
        this.mapper = mapper;
        this.properties = properties;
    }

    @Override
    public void pollWorkflowTask(PollWorkflowTaskRequest request, StreamObserver<PollWorkflowTaskResponse> out) {
        respond(out, () -> {
            requireQueue(request.getTaskQueue());
            return service.pollWorkflowTask(request.getTaskQueue(), request.getWorkerIdentity(), maxWait(),
                    callerGone())
                    .map(lease -> PollWorkflowTaskResponse.newBuilder()
                            .setTaskToken(TaskTokens.encode(lease.task().taskId(), lease.task().leaseToken()))
                            .setWorkflowId(lease.task().workflowId())
                            .setWorkflowType(lease.workflowType())
                            .addAllHistory(lease.history().stream().map(mapper::toProto).toList())
                            .putAllTraceContext(lease.task().traceContext())
                            .build())
                    .orElse(PollWorkflowTaskResponse.getDefaultInstance());
        });
    }

    @Override
    public void completeWorkflowTask(CompleteWorkflowTaskRequest request,
                                     StreamObserver<CompleteWorkflowTaskResponse> out) {
        respond(out, () -> {
            List<Command> commands = request.getCommandsList().stream().map(mapper::toCommand).toList();
            service.completeWorkflowTask(TaskTokens.decode(request.getTaskToken()), commands);
            return CompleteWorkflowTaskResponse.getDefaultInstance();
        });
    }

    @Override
    public void failWorkflowTask(FailWorkflowTaskRequest request, StreamObserver<FailWorkflowTaskResponse> out) {
        respond(out, () -> {
            service.failWorkflowTask(TaskTokens.decode(request.getTaskToken()), mapper.toFailure(request.getFailure()));
            return FailWorkflowTaskResponse.getDefaultInstance();
        });
    }

    @Override
    public void pollActivityTask(PollActivityTaskRequest request, StreamObserver<PollActivityTaskResponse> out) {
        respond(out, () -> {
            requireQueue(request.getTaskQueue());
            return service.pollActivityTask(request.getTaskQueue(), request.getWorkerIdentity(), maxWait(),
                    callerGone())
                    .map(this::toActivityResponse)
                    .orElse(PollActivityTaskResponse.getDefaultInstance());
        });
    }

    private PollActivityTaskResponse toActivityResponse(TaskRow task) {
        var builder = PollActivityTaskResponse.newBuilder()
                .setTaskToken(TaskTokens.encode(task.taskId(), task.leaseToken()))
                .setWorkflowId(task.workflowId())
                .setActivitySeq(task.activitySeq())
                .setActivityType(task.activityType())
                .setInput(mapper.toProto(task.input()))
                .setAttempt(task.attempt())
                .setHeartbeatDetails(mapper.toProto(task.heartbeatDetails()))
                .setStartToCloseTimeout(ProtoMapper.toProto(task.options().startToCloseTimeout()))
                .setIdempotencyKey(task.workflowId() + "/" + task.activitySeq())
                .putAllTraceContext(task.traceContext());
        if (task.options().heartbeatTimeout() != null) {
            builder.setHeartbeatTimeout(ProtoMapper.toProto(task.options().heartbeatTimeout()));
        }
        return builder.build();
    }

    @Override
    public void recordActivityHeartbeat(RecordActivityHeartbeatRequest request,
                                        StreamObserver<RecordActivityHeartbeatResponse> out) {
        respond(out, () -> {
            service.recordHeartbeat(TaskTokens.decode(request.getTaskToken()), mapper.toPayload(request.getDetails()));
            return RecordActivityHeartbeatResponse.getDefaultInstance();
        });
    }

    @Override
    public void completeActivityTask(CompleteActivityTaskRequest request,
                                     StreamObserver<CompleteActivityTaskResponse> out) {
        respond(out, () -> {
            service.completeActivityTask(TaskTokens.decode(request.getTaskToken()), mapper.toPayload(request.getResult()));
            return CompleteActivityTaskResponse.getDefaultInstance();
        });
    }

    @Override
    public void failActivityTask(FailActivityTaskRequest request, StreamObserver<FailActivityTaskResponse> out) {
        respond(out, () -> {
            service.failActivityTask(TaskTokens.decode(request.getTaskToken()),
                    mapper.toFailure(request.getFailure()), request.getFailure().getNonRetryable());
            return FailActivityTaskResponse.getDefaultInstance();
        });
    }

    // ---------- helpers ----------

    /** Captured on the request thread: gRPC marks the call's Context cancelled when the client goes away. */
    private static BooleanSupplier callerGone() {
        Context call = Context.current();
        return call::isCancelled;
    }

    /** The configured long-poll timeout, shortened if the client's own deadline is sooner. */
    private Duration maxWait() {
        Duration wait = properties.poll().longPollTimeout();
        Deadline deadline = Context.current().getDeadline();
        if (deadline != null) {
            Duration clientRemaining = Duration.ofMillis(deadline.timeRemaining(TimeUnit.MILLISECONDS))
                    .minus(DEADLINE_MARGIN);
            if (clientRemaining.compareTo(wait) < 0) {
                wait = clientRemaining.isNegative() ? Duration.ZERO : clientRemaining;
            }
        }
        return wait;
    }

    private static void requireQueue(String queue) {
        if (queue == null || queue.isBlank()) {
            throw new IllegalArgumentException("task_queue is required");
        }
    }

    private static <T> void respond(StreamObserver<T> out, Supplier<T> call) {
        try {
            out.onNext(call.get());
            out.onCompleted();
        } catch (StaleLeaseException e) {
            out.onError(Status.FAILED_PRECONDITION.withDescription(e.getMessage()).asRuntimeException());
        } catch (TaskNotFoundException | WorkflowNotFoundException e) {
            out.onError(Status.NOT_FOUND.withDescription(e.getMessage()).asRuntimeException());
        } catch (InvalidCommandException | IllegalArgumentException e) {
            out.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (RuntimeException e) {
            log.error("Unexpected error handling worker request", e);
            out.onError(Status.INTERNAL.withDescription("internal error").asRuntimeException());
        }
    }
}

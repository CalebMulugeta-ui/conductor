package dev.conductor.testkit;

import com.google.protobuf.ByteString;
import dev.conductor.proto.v1.Payload;
import dev.conductor.proto.v1.RecordActivityHeartbeatRequest;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import java.nio.charset.StandardCharsets;

/** What an activity can see and do while running. */
public final class ActivityContext {

    private final WorkerServiceGrpc.WorkerServiceBlockingStub stub;
    private final ByteString taskToken;
    private final String workflowId;
    private final int attempt;
    private final String idempotencyKey;
    private final String heartbeatDetails;

    ActivityContext(WorkerServiceGrpc.WorkerServiceBlockingStub stub, ByteString taskToken, String workflowId,
                    int attempt, String idempotencyKey, String heartbeatDetails) {
        this.stub = stub;
        this.taskToken = taskToken;
        this.workflowId = workflowId;
        this.attempt = attempt;
        this.idempotencyKey = idempotencyKey;
        this.heartbeatDetails = heartbeatDetails;
    }

    public String workflowId() {
        return workflowId;
    }

    /** 1 for the first attempt, 2 for the first retry, ... */
    public int attempt() {
        return attempt;
    }

    /** Stable across retries: pass it downstream to deduplicate side effects. */
    public String idempotencyKey() {
        return idempotencyKey;
    }

    /** Progress recorded by a previous attempt's heartbeat (JSON), or null. */
    public String heartbeatDetails() {
        return heartbeatDetails;
    }

    /** Proves this worker is alive and optionally records progress (JSON) for a retry to resume from. */
    public void heartbeat(String detailsJson) {
        RecordActivityHeartbeatRequest.Builder request = RecordActivityHeartbeatRequest.newBuilder().setTaskToken(taskToken);
        if (detailsJson != null) {
            request.setDetails(Payload.newBuilder()
                    .setData(ByteString.copyFrom(detailsJson, StandardCharsets.UTF_8))
                    .setEncoding("json/plain"));
        }
        stub.recordActivityHeartbeat(request.build());
    }
}

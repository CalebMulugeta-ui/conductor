package dev.conductor.server.grpc;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import dev.conductor.server.worker.TaskToken;
import java.util.UUID;

/**
 * Task tokens are opaque to workers: they get bytes and hand them back. That lets the engine change what
 * a token contains (e.g. add a node id or a signature) without changing any SDK.
 */
final class TaskTokens {
    private TaskTokens() {
    }

    static ByteString encode(long taskId, UUID leaseToken) {
        return dev.conductor.proto.v1.TaskToken.newBuilder()
                .setTaskId(taskId)
                .setLeaseToken(leaseToken.toString())
                .build()
                .toByteString();
    }

    static TaskToken decode(ByteString bytes) {
        try {
            dev.conductor.proto.v1.TaskToken token = dev.conductor.proto.v1.TaskToken.parseFrom(bytes);
            if (token.getTaskId() <= 0 || token.getLeaseToken().isEmpty()) {
                throw new IllegalArgumentException("malformed task token");
            }
            return new TaskToken(token.getTaskId(), UUID.fromString(token.getLeaseToken()));
        } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
            throw new IllegalArgumentException("malformed task token", e);
        }
    }
}

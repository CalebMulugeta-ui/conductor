package dev.conductor.server.worker;

import java.util.UUID;

/** Identifies one lease on one task. Encoded as opaque bytes for workers (see grpc.TaskTokens). */
public record TaskToken(long taskId, UUID leaseToken) {
}

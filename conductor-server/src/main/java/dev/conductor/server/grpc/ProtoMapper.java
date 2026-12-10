package dev.conductor.server.grpc;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.RetryPolicy;
import dev.conductor.core.command.CancelTimer;
import dev.conductor.core.command.Command;
import dev.conductor.core.command.CompleteWorkflow;
import dev.conductor.core.command.FailWorkflow;
import dev.conductor.core.command.ScheduleActivity;
import dev.conductor.core.command.StartTimer;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.proto.v1.HistoryEvent;
import dev.conductor.server.persistence.EventCodec;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.springframework.stereotype.Component;

/**
 * Converts between protobuf messages and core types. This is the trust boundary for worker input:
 * payloads must be valid JSON (the engine stores them as jsonb and embeds them raw in API responses),
 * and options get the documented defaults.
 */
@Component
class ProtoMapper {

    static final String JSON_ENCODING = "json/plain";

    private final ObjectMapper json = new ObjectMapper();
    private final EventCodec codec;

    ProtoMapper(EventCodec codec) {
        this.codec = codec;
    }

    // ---------- payloads ----------

    /** Null for an absent/empty payload. Rejects unknown encodings and malformed JSON. */
    Payload toPayload(dev.conductor.proto.v1.Payload proto) {
        if (proto == null || proto.getData().isEmpty()) {
            return null;
        }
        if (!proto.getEncoding().isEmpty() && !proto.getEncoding().equals(JSON_ENCODING)) {
            throw new IllegalArgumentException("unsupported payload encoding '" + proto.getEncoding() + "'");
        }
        String text = proto.getData().toString(StandardCharsets.UTF_8);
        try {
            json.readTree(text);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("payload is not valid JSON", e);
        }
        return new Payload(text);
    }

    dev.conductor.proto.v1.Payload toProto(Payload payload) {
        if (payload == null) {
            return dev.conductor.proto.v1.Payload.getDefaultInstance();
        }
        return dev.conductor.proto.v1.Payload.newBuilder()
                .setData(ByteString.copyFrom(payload.json(), StandardCharsets.UTF_8))
                .setEncoding(JSON_ENCODING)
                .build();
    }

    // ---------- failures ----------

    Failure toFailure(dev.conductor.proto.v1.Failure proto) {
        String type = proto.getType().isBlank() ? "Error" : proto.getType();
        return new Failure(type, proto.getMessage());
    }

    // ---------- commands ----------

    Command toCommand(dev.conductor.proto.v1.Command proto) {
        return switch (proto.getCommandCase()) {
            case SCHEDULE_ACTIVITY -> {
                var c = proto.getScheduleActivity();
                yield new ScheduleActivity(c.getActivitySeq(), c.getActivityType(),
                        c.getTaskQueue().isBlank() ? null : c.getTaskQueue(),
                        toPayload(c.getInput()), c.hasOptions() ? toOptions(c.getOptions()) : null);
            }
            case COMPLETE_WORKFLOW -> new CompleteWorkflow(toPayload(proto.getCompleteWorkflow().getResult()));
            case FAIL_WORKFLOW -> new FailWorkflow(toFailure(proto.getFailWorkflow().getFailure()));
            case START_TIMER -> new StartTimer(proto.getStartTimer().getTimerSeq(),
                    toDuration(proto.getStartTimer().getDuration()));
            case CANCEL_TIMER -> new CancelTimer(proto.getCancelTimer().getTimerSeq());
            case COMMAND_NOT_SET -> throw new IllegalArgumentException("command not set");
        };
    }

    ActivityOptions toOptions(dev.conductor.proto.v1.ActivityOptions o) {
        return new ActivityOptions(
                o.hasStartToCloseTimeout() ? toDuration(o.getStartToCloseTimeout()) : Duration.ofSeconds(60),
                o.hasHeartbeatTimeout() ? toDuration(o.getHeartbeatTimeout()) : null,
                o.hasScheduleToCloseTimeout() ? toDuration(o.getScheduleToCloseTimeout()) : null,
                o.hasRetryPolicy() ? toRetryPolicy(o.getRetryPolicy()) : null);
    }

    private RetryPolicy toRetryPolicy(dev.conductor.proto.v1.RetryPolicy p) {
        Duration initial = p.hasInitialInterval() ? toDuration(p.getInitialInterval()) : Duration.ofSeconds(1);
        return new RetryPolicy(
                initial,
                p.getBackoffCoefficient() == 0 ? 2.0 : p.getBackoffCoefficient(),
                p.hasMaximumInterval() ? toDuration(p.getMaximumInterval()) : initial.multipliedBy(100),
                p.getMaximumAttempts(),
                p.getNonRetryableErrorTypesList());
    }

    // ---------- history ----------

    HistoryEvent toProto(RecordedEvent event) {
        return HistoryEvent.newBuilder()
                .setSeq(event.seq())
                .setEventType(event.event().eventType())
                .setTimestamp(Timestamp.newBuilder()
                        .setSeconds(event.recordedAt().getEpochSecond())
                        .setNanos(event.recordedAt().getNano()))
                .setAttributesJson(codec.toJson(event.event()))
                .build();
    }

    // ---------- durations ----------

    static Duration toDuration(com.google.protobuf.Duration d) {
        return Duration.ofSeconds(d.getSeconds(), d.getNanos());
    }

    static com.google.protobuf.Duration toProto(Duration d) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(d.getSeconds()).setNanos(d.getNano()).build();
    }
}

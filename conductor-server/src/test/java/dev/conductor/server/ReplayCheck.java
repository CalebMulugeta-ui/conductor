package dev.conductor.server;

import dev.conductor.core.history.RecordedEvent;
import dev.conductor.proto.v1.HistoryEvent;
import dev.conductor.server.persistence.EventCodec;
import dev.conductor.testkit.ReplayVerifier;
import dev.conductor.testkit.WorkflowFunction;
import java.util.List;

/** Runs the testkit's {@link ReplayVerifier} on a history read from the engine's database. */
public final class ReplayCheck {

    private static final EventCodec CODEC = new EventCodec();

    private ReplayCheck() {
    }

    /** Every past workflow task's decisions, re-derived from its history prefix, must match what was recorded. */
    public static List<String> mismatches(WorkflowFunction workflow, String workflowId, List<RecordedEvent> history) {
        return ReplayVerifier.mismatches(workflow, workflowId, toProto(history));
    }

    /** The same encoding the engine sends to workers (SPEC §5.2): JSON attributes per event. */
    public static List<HistoryEvent> toProto(List<RecordedEvent> history) {
        return history.stream()
                .map(e -> HistoryEvent.newBuilder()
                        .setSeq(e.seq())
                        .setEventType(e.event().eventType())
                        .setAttributesJson(CODEC.toJson(e.event()))
                        .build())
                .toList();
    }
}

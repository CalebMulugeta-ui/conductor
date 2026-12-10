package dev.conductor.testkit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.HistoryEvent;
import dev.conductor.proto.v1.Payload;
import dev.conductor.proto.v1.ScheduleActivityCommand;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Replays a workflow against its history (SPEC §3.1). Each {@link #executeActivity} call gets the next
 * activitySeq (1, 2, 3, ...):
 * <ul>
 *   <li>history has a result for that seq: return it immediately (no work is redone);
 *   <li>scheduled but no result yet: the workflow is blocked, so stop here;
 *   <li>not scheduled: emit a ScheduleActivity command, then stop.
 * </ul>
 * Sequential workflows only. Replay is checked against history: calling a different activity type at a
 * recorded seq, or never reaching a recorded activity, throws {@link NonDeterminismError} (SPEC §6.5).
 * Only the activity type is compared, not the input (Temporal does the same): inputs are usually built
 * from recorded results anyway, and comparing them would block harmless fixes to in-flight workflows.
 */
public final class WorkflowContext {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final String workflowId;
    private final String inputJson;
    private final Map<Long, Long> scheduledSeqByActivitySeq = new HashMap<>();
    private final Map<Long, String> activityTypeByActivitySeq = new TreeMap<>();
    private final Map<Long, JsonNode> outcomeByScheduledSeq = new HashMap<>();
    private final Map<Long, String> outcomeTypeByScheduledSeq = new HashMap<>();
    private final List<Command> commands = new ArrayList<>();
    private long nextActivitySeq = 1;

    WorkflowContext(String workflowId, List<HistoryEvent> history) {
        this.workflowId = workflowId;
        String input = null;
        for (HistoryEvent event : history) {
            JsonNode attrs = parse(event.getAttributesJson());
            switch (event.getEventType()) {
                case "WorkflowExecutionStarted" -> input = jsonOrNull(attrs.get("input"));
                case "ActivityTaskScheduled" -> {
                    long activitySeq = attrs.get("activitySeq").asLong();
                    scheduledSeqByActivitySeq.put(activitySeq, event.getSeq());
                    activityTypeByActivitySeq.put(activitySeq, attrs.get("activityType").asText());
                }
                case "ActivityTaskCompleted", "ActivityTaskFailed", "ActivityTaskTimedOut" -> {
                    long scheduledSeq = attrs.get("scheduledSeq").asLong();
                    outcomeByScheduledSeq.put(scheduledSeq, attrs);
                    outcomeTypeByScheduledSeq.put(scheduledSeq, event.getEventType());
                }
                default -> {
                }
            }
        }
        this.inputJson = input;
    }

    public String workflowId() {
        return workflowId;
    }

    String inputJson() {
        return inputJson;
    }

    List<Command> commands() {
        return commands;
    }

    public String executeActivity(String activityType, String inputJson) {
        return executeActivity(activityType, inputJson, null);
    }

    /** Returns the activity's JSON result; throws ActivityFailedException if it finally failed. */
    public String executeActivity(String activityType, String inputJson, ActivityOptions options) {
        long activitySeq = nextActivitySeq++;
        Long scheduledSeq = scheduledSeqByActivitySeq.get(activitySeq);
        String recordedType = activityTypeByActivitySeq.get(activitySeq);
        if (recordedType != null && !recordedType.equals(activityType)) {
            throw new NonDeterminismError("activitySeq " + activitySeq + ": history recorded activity '"
                    + recordedType + "' but the workflow code now calls '" + activityType + "'");
        }
        if (scheduledSeq == null) {
            ScheduleActivityCommand.Builder command = ScheduleActivityCommand.newBuilder()
                    .setActivitySeq(activitySeq)
                    .setActivityType(activityType);
            if (inputJson != null) {
                command.setInput(payload(inputJson));
            }
            if (options != null) {
                command.setOptions(options);
            }
            commands.add(Command.newBuilder().setScheduleActivity(command).build());
            throw new WorkflowBlocked();
        }
        JsonNode outcome = outcomeByScheduledSeq.get(scheduledSeq);
        if (outcome == null) {
            throw new WorkflowBlocked(); // scheduled, still running
        }
        return switch (outcomeTypeByScheduledSeq.get(scheduledSeq)) {
            case "ActivityTaskCompleted" -> jsonOrNull(outcome.get("result"));
            case "ActivityTaskFailed" -> throw new ActivityFailedException(
                    outcome.get("failure").get("type").asText(), outcome.get("failure").get("message").asText());
            default -> throw new ActivityFailedException("Timeout", outcome.get("timeoutType").asText());
        };
    }

    /**
     * Called after the run ends (completed, failed or blocked). Sequential code reaches activities in
     * seq order, so a recorded activitySeq at or beyond the next unused one means the code took a
     * different path than when the history was written.
     */
    void requireAllRecordedActivitiesReached() {
        activityTypeByActivitySeq.forEach((activitySeq, type) -> {
            if (activitySeq >= nextActivitySeq) {
                throw new NonDeterminismError("history recorded activity '" + type + "' at activitySeq "
                        + activitySeq + " but the workflow code no longer reaches it (it stopped after "
                        + (nextActivitySeq - 1) + " activities)");
            }
        });
    }

    static Payload payload(String json) {
        return Payload.newBuilder()
                .setData(ByteString.copyFrom(json, StandardCharsets.UTF_8))
                .setEncoding("json/plain")
                .build();
    }

    private static JsonNode parse(String json) {
        try {
            return JSON.readTree(json);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String jsonOrNull(JsonNode node) {
        return node == null || node.isNull() ? null : node.toString();
    }
}

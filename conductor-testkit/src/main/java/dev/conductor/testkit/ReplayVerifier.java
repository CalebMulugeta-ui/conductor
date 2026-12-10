package dev.conductor.testkit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.HistoryEvent;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Checks that workflow code is deterministic against a real history: for every workflow task that
 * completed, replays the code on exactly the history that task's worker saw (everything up to its
 * {@code WorkflowTaskStarted}) and compares the commands it produces now with the command events that
 * were recorded after that task's {@code WorkflowTaskCompleted}.
 *
 * <p>If every past decision is reproduced, then any future replay (after a crash, on another worker)
 * makes the same decisions too. That is the property durable execution depends on, checked directly
 * instead of argued.
 *
 * <p>One recorded difference is legal: a {@code CancelTimer} for a timer that fired while the task was in
 * flight is dropped by the engine (SPEC §6.8), so it is ignored when comparing.
 */
public final class ReplayVerifier {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> COMMAND_EVENTS = Set.of("ActivityTaskScheduled", "TimerStarted",
            "TimerCanceled", "WorkflowExecutionCompleted", "WorkflowExecutionFailed");

    private ReplayVerifier() {
    }

    /** Returns every disagreement found (empty = deterministic for this history). */
    public static List<String> mismatches(WorkflowFunction workflow, String workflowId, List<HistoryEvent> history) {
        List<String> mismatches = new ArrayList<>();
        for (int i = 0; i < history.size(); i++) {
            HistoryEvent event = history.get(i);
            if (!event.getEventType().equals("WorkflowTaskCompleted")) {
                continue;
            }
            long startedSeq = attrs(event).get("startedSeq").asLong();
            List<HistoryEvent> seenByWorker = history.subList(0, (int) startedSeq);
            WorkflowTaskResult result = WorkflowReplayer.replay(workflow, workflowId, seenByWorker);
            String where = "workflow task started at seq " + startedSeq + ": ";
            if (result.failure() != null) {
                mismatches.add(where + "replay failed with " + result.failure().getType() + ": "
                        + result.failure().getMessage());
                continue;
            }
            List<String> replayed = new ArrayList<>();
            for (Command command : result.commands()) {
                if (!cancelOfTimerThatFiredBefore(command, history, event.getSeq())) {
                    replayed.add(describe(command));
                }
            }
            List<String> recorded = new ArrayList<>();
            for (int j = i + 1; j < history.size() && COMMAND_EVENTS.contains(history.get(j).getEventType()); j++) {
                recorded.add(describe(history.get(j)));
            }
            if (!replayed.equals(recorded)) {
                mismatches.add(where + "recorded " + recorded + " but replay produced " + replayed);
            }
        }
        return mismatches;
    }

    private static boolean cancelOfTimerThatFiredBefore(Command command, List<HistoryEvent> history, long seq) {
        if (command.getCommandCase() != Command.CommandCase.CANCEL_TIMER) {
            return false;
        }
        long timerSeq = command.getCancelTimer().getTimerSeq();
        return history.stream().anyMatch(e -> e.getSeq() < seq && e.getEventType().equals("TimerFired")
                && attrs(e).get("timerSeq").asLong() == timerSeq);
    }

    private static String describe(Command c) {
        return switch (c.getCommandCase()) {
            case SCHEDULE_ACTIVITY -> "activity " + c.getScheduleActivity().getActivitySeq() + " "
                    + c.getScheduleActivity().getActivityType();
            case START_TIMER -> "start timer " + c.getStartTimer().getTimerSeq();
            case CANCEL_TIMER -> "cancel timer " + c.getCancelTimer().getTimerSeq();
            case COMPLETE_WORKFLOW -> "complete " + normalize(
                    c.getCompleteWorkflow().getResult().getData().toString(StandardCharsets.UTF_8));
            case FAIL_WORKFLOW -> "fail " + c.getFailWorkflow().getFailure().getType();
            case COMMAND_NOT_SET -> "unset command";
        };
    }

    private static String describe(HistoryEvent e) {
        JsonNode a = attrs(e);
        return switch (e.getEventType()) {
            case "ActivityTaskScheduled" -> "activity " + a.get("activitySeq").asLong() + " "
                    + a.get("activityType").asText();
            case "TimerStarted" -> "start timer " + a.get("timerSeq").asLong();
            case "TimerCanceled" -> "cancel timer " + a.get("timerSeq").asLong();
            case "WorkflowExecutionCompleted" -> "complete " + normalize(
                    a.hasNonNull("result") ? a.get("result").toString() : "");
            case "WorkflowExecutionFailed" -> "fail " + a.get("failure").get("type").asText();
            default -> throw new IllegalStateException("not a command event: " + e.getEventType());
        };
    }

    /** Postgres jsonb reformats JSON, so results are compared as parsed trees, not text. */
    private static String normalize(String json) {
        if (json.isEmpty()) {
            return "";
        }
        try {
            return Objects.toString(JSON.readTree(json));
        } catch (IOException e) {
            return json;
        }
    }

    private static JsonNode attrs(HistoryEvent e) {
        try {
            return JSON.readTree(e.getAttributesJson());
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }
}

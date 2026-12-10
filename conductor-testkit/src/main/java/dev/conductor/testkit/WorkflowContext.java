package dev.conductor.testkit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.proto.v1.CancelTimerCommand;
import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.HistoryEvent;
import dev.conductor.proto.v1.Payload;
import dev.conductor.proto.v1.ScheduleActivityCommand;
import dev.conductor.proto.v1.StartTimerCommand;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * Replays a workflow against its history (SPEC §3.1). Every durable step (an activity, a sleep, a
 * wait-for-signal timeout) takes the next number from one counter, its <em>seq</em> (1, 2, 3, ...).
 * For an activity:
 * <ul>
 *   <li>history has a result for that seq: return it immediately (no work is redone);
 *   <li>scheduled but no result yet: the workflow is blocked, so stop here;
 *   <li>not scheduled: emit a ScheduleActivity command, then stop.
 * </ul>
 * Timers work the same way with StartTimer / TimerFired.
 *
 * <p>Sequential workflows only. Replay is checked against history (SPEC §6.5): a different kind of step
 * at a recorded seq (activity 'refund' where history has activity 'charge', or an activity where history
 * has a timer), or a recorded step the code no longer reaches, throws {@link NonDeterminismError}. Only
 * the step kind and activity type are compared, not inputs (Temporal does the same): inputs are usually
 * built from recorded results anyway, and comparing them would block harmless fixes to in-flight workflows.
 */
public final class WorkflowContext {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String TIMER_STEP = "timer";

    private record Signal(long eventSeq, String payloadJson) {
    }

    private final String workflowId;
    private final String inputJson;
    /** seq → description of the step history recorded there ("activity 'charge'", "timer"). */
    private final Map<Long, String> recordedStepBySeq = new TreeMap<>();
    private final Map<Long, Long> scheduledSeqByActivitySeq = new HashMap<>();
    private final Map<Long, JsonNode> outcomeByScheduledSeq = new HashMap<>();
    private final Map<Long, String> outcomeTypeByScheduledSeq = new HashMap<>();
    /** timerSeq → history seq of its TimerFired event. */
    private final Map<Long, Long> timerFiredAt = new HashMap<>();
    private final Set<Long> canceledTimers = new HashSet<>();
    /** Signals per name in history order; {@link #consumedSignals} says how many each wait has taken. */
    private final Map<String, List<Signal>> signalsByName = new HashMap<>();
    private final Map<String, Integer> consumedSignals = new HashMap<>();
    private final List<Command> commands = new ArrayList<>();
    private long nextSeq = 1;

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
                    recordedStepBySeq.put(activitySeq, activityStep(attrs.get("activityType").asText()));
                }
                case "ActivityTaskCompleted", "ActivityTaskFailed", "ActivityTaskTimedOut" -> {
                    long scheduledSeq = attrs.get("scheduledSeq").asLong();
                    outcomeByScheduledSeq.put(scheduledSeq, attrs);
                    outcomeTypeByScheduledSeq.put(scheduledSeq, event.getEventType());
                }
                case "TimerStarted" -> recordedStepBySeq.put(attrs.get("timerSeq").asLong(), TIMER_STEP);
                case "TimerFired" -> timerFiredAt.put(attrs.get("timerSeq").asLong(), event.getSeq());
                case "TimerCanceled" -> canceledTimers.add(attrs.get("timerSeq").asLong());
                case "SignalReceived" -> signalsByName
                        .computeIfAbsent(attrs.get("signalName").asText(), k -> new ArrayList<>())
                        .add(new Signal(event.getSeq(), payloadOrJsonNull(attrs.get("payload"))));
                default -> {
                }
            }
        }
        this.inputJson = input;
    }

    private static String activityStep(String activityType) {
        return "activity '" + activityType + "'";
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

    // ---------- activities ----------

    public String executeActivity(String activityType, String inputJson) {
        return executeActivity(activityType, inputJson, null);
    }

    /** Returns the activity's JSON result; throws ActivityFailedException if it finally failed. */
    public String executeActivity(String activityType, String inputJson, ActivityOptions options) {
        long activitySeq = claimSeq(activityStep(activityType));
        Long scheduledSeq = scheduledSeqByActivitySeq.get(activitySeq);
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

    // ---------- timers ----------

    /** A durable sleep: survives worker and engine restarts, because only history remembers it. */
    public void sleep(Duration duration) {
        long timerSeq = claimSeq(TIMER_STEP);
        if (!recordedStepBySeq.containsKey(timerSeq)) {
            startTimer(timerSeq, duration);
            throw new WorkflowBlocked();
        }
        if (!timerFiredAt.containsKey(timerSeq)) {
            throw new WorkflowBlocked();
        }
    }

    // ---------- signals ----------

    /**
     * Waits for the next signal with this name and returns its JSON payload ({@code "null"} if it had none).
     * Signals are buffered in history, so one sent before the workflow got here is returned immediately.
     * Uses no seq: it never emits a command.
     */
    public String waitForSignal(String signalName) {
        Signal next = nextUnconsumed(signalName);
        if (next == null) {
            throw new WorkflowBlocked();
        }
        consume(signalName);
        return next.payloadJson();
    }

    /**
     * Waits for the next signal with this name and returns its JSON payload ({@code "null"} if it had
     * none), or gives up after {@code timeout} and returns empty.
     *
     * <p>Who wins is decided by <em>history order</em>, never by when this code happens to run: the
     * signal wins if it is recorded before {@code TimerFired}. A run that sees neither just blocks, without
     * committing to an outcome, so every replay of the same history makes the same choice (SPEC §6.8).
     *
     * <p>Always claims a seq for the timeout timer, even when the signal is already there and no timer is
     * started. Otherwise later steps' seqs would depend on <em>when</em> the signal arrived: a run that
     * started a timer and a later replay that finds the signal would number the next activity differently.
     */
    public Optional<String> waitForSignal(String signalName, Duration timeout) {
        long timerSeq = claimSeq(TIMER_STEP);
        boolean timerStarted = recordedStepBySeq.containsKey(timerSeq);
        Long firedAt = timerFiredAt.get(timerSeq);
        Signal next = nextUnconsumed(signalName);

        if (next != null && (firedAt == null || next.eventSeq() < firedAt)) {
            consume(signalName);
            if (timerStarted && firedAt == null && !canceledTimers.contains(timerSeq)) {
                cancelTimer(timerSeq); // the timeout is moot; don't leave it to wake the workflow later
            }
            return Optional.of(next.payloadJson());
        }
        if (firedAt != null) {
            return Optional.empty(); // timed out
        }
        if (!timerStarted) {
            startTimer(timerSeq, timeout);
        }
        throw new WorkflowBlocked();
    }

    private Signal nextUnconsumed(String signalName) {
        List<Signal> signals = signalsByName.getOrDefault(signalName, List.of());
        int consumed = consumedSignals.getOrDefault(signalName, 0);
        return consumed < signals.size() ? signals.get(consumed) : null;
    }

    private void consume(String signalName) {
        consumedSignals.merge(signalName, 1, Integer::sum);
    }

    // ---------- determinism ----------

    /** Takes the next seq and checks that history recorded the same kind of step there (if anything). */
    private long claimSeq(String step) {
        long seq = nextSeq++;
        String recorded = recordedStepBySeq.get(seq);
        if (recorded != null && !recorded.equals(step)) {
            throw new NonDeterminismError("seq " + seq + ": history recorded " + recorded
                    + " but the workflow code now calls " + step);
        }
        return seq;
    }

    /**
     * Called after the run ends (completed, failed or blocked). Sequential code reaches steps in seq
     * order, so a recorded seq at or beyond the next unused one means the code took a different path than
     * when the history was written.
     */
    void requireAllRecordedStepsReached() {
        recordedStepBySeq.forEach((seq, step) -> {
            if (seq >= nextSeq) {
                throw new NonDeterminismError("history recorded " + step + " at seq " + seq
                        + " but the workflow code no longer reaches it (it stopped after "
                        + (nextSeq - 1) + " steps)");
            }
        });
    }

    // ---------- helpers ----------

    private void startTimer(long timerSeq, Duration duration) {
        commands.add(Command.newBuilder().setStartTimer(StartTimerCommand.newBuilder()
                .setTimerSeq(timerSeq)
                .setDuration(com.google.protobuf.Duration.newBuilder()
                        .setSeconds(duration.getSeconds()).setNanos(duration.getNano()))).build());
    }

    private void cancelTimer(long timerSeq) {
        commands.add(Command.newBuilder()
                .setCancelTimer(CancelTimerCommand.newBuilder().setTimerSeq(timerSeq)).build());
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

    private static String payloadOrJsonNull(JsonNode node) {
        return node == null ? "null" : node.toString();
    }

    private static String jsonOrNull(JsonNode node) {
        return node == null || node.isNull() ? null : node.toString();
    }
}

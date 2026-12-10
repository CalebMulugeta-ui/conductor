package dev.conductor.core.check;

import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskFailed;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.ActivityTaskTimedOut;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.SignalReceived;
import dev.conductor.core.history.TimerCanceled;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import dev.conductor.core.state.IllegalTransitionException;
import dev.conductor.core.state.WorkflowState;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Checks a stored history against the rules every history must satisfy, and returns all violations
 * (empty = valid). Used by the fault-injection tests as their oracle after hundreds of crashes.
 *
 * <p>Why not just replay with {@link WorkflowState}? The engine validated every event with that reducer
 * before writing it, so a reducer bug would also be a checker bug, and the test could never catch it.
 * This class re-derives the rules on its own with simple bookkeeping. It then also runs the reducer,
 * because a history the engine's own reducer rejects means the workflow could never be loaded again.
 */
public final class HistoryInvariants {

    private HistoryInvariants() {
    }

    public static List<String> violations(List<RecordedEvent> history) {
        if (history.isEmpty()) {
            return List.of("history is empty");
        }
        List<String> violations = new ArrayList<>(new Checker().check(history));
        try {
            WorkflowState.replay(history);
        } catch (IllegalTransitionException e) {
            violations.add("reducer rejected history: " + e.getMessage());
        }
        return violations;
    }

    private static final class Checker {
        private final List<String> violations = new ArrayList<>();
        private final Map<Long, Long> scheduledSeqByActivitySeq = new HashMap<>();
        /** Activity scheduled-event seq → seq of its outcome event, or null while open. */
        private final Map<Long, Long> activityClosedAt = new HashMap<>();
        private final Map<Long, Long> startedSeqByTimerSeq = new HashMap<>();
        /** timerSeq → seq of its TimerFired/TimerCanceled event, or null while open. */
        private final Map<Long, Long> timerClosedAt = new HashMap<>();
        private final Map<String, Long> seqBySignalRequestId = new HashMap<>();
        private Long openTaskScheduledSeq;
        private Long openTaskStartedSeq;
        private Long terminalSeq;
        private boolean inCommandBatch;
        private long seq;

        List<String> check(List<RecordedEvent> history) {
            long expectedSeq = 1;
            for (RecordedEvent recorded : history) {
                seq = recorded.seq();
                if (seq != expectedSeq) {
                    violation("expected seq " + expectedSeq);
                }
                expectedSeq = seq + 1;
                checkEvent(recorded.event(), recorded == history.getFirst());
            }
            return violations;
        }

        private void checkEvent(HistoryEvent event, boolean first) {
            if (first && !(event instanceof WorkflowExecutionStarted)) {
                violation("first event must be WorkflowExecutionStarted, got " + event.eventType());
            }
            if (terminalSeq != null) {
                violation("event after terminal event at seq " + terminalSeq);
            }
            if (event.isCommandEvent() && !inCommandBatch) {
                violation("command event " + event.eventType() + " outside a command batch "
                        + "(command events must directly follow WorkflowTaskCompleted)");
            }
            inCommandBatch = event instanceof WorkflowTaskCompleted || event.isCommandEvent();

            switch (event) {
                case WorkflowExecutionStarted e -> {
                    if (!first) {
                        violation("duplicate WorkflowExecutionStarted");
                    }
                }
                case WorkflowTaskScheduled e -> {
                    if (openTaskScheduledSeq != null) {
                        violation("workflow task scheduled at seq " + openTaskScheduledSeq + " is still open");
                    }
                    openTaskScheduledSeq = seq;
                    openTaskStartedSeq = null;
                }
                case WorkflowTaskStarted e -> {
                    if (openTaskScheduledSeq == null || openTaskScheduledSeq != e.scheduledSeq()) {
                        violation("WorkflowTaskStarted references seq " + e.scheduledSeq()
                                + " but the open workflow task is " + openTaskScheduledSeq);
                    } else if (openTaskStartedSeq != null) {
                        violation("workflow task scheduled at seq " + e.scheduledSeq()
                                + " already started at seq " + openTaskStartedSeq);
                    } else {
                        openTaskStartedSeq = seq;
                    }
                }
                case WorkflowTaskCompleted e -> closeWorkflowTask(e, e.scheduledSeq(), e.startedSeq());
                case WorkflowTaskFailed e -> closeWorkflowTask(e, e.scheduledSeq(), e.startedSeq());
                case WorkflowTaskTimedOut e -> closeWorkflowTask(e, e.scheduledSeq(), e.startedSeq());
                case ActivityTaskScheduled e -> {
                    Long earlier = scheduledSeqByActivitySeq.putIfAbsent(e.activitySeq(), seq);
                    if (earlier != null) {
                        violation("activitySeq " + e.activitySeq() + " already scheduled at seq " + earlier);
                    }
                    activityClosedAt.put(seq, null);
                }
                case ActivityTaskCompleted e -> closeActivity(e.scheduledSeq());
                case ActivityTaskFailed e -> closeActivity(e.scheduledSeq());
                case ActivityTaskTimedOut e -> closeActivity(e.scheduledSeq());
                case TimerStarted e -> {
                    Long earlier = startedSeqByTimerSeq.putIfAbsent(e.timerSeq(), seq);
                    if (earlier != null) {
                        violation("timerSeq " + e.timerSeq() + " already started at seq " + earlier);
                    } else {
                        timerClosedAt.put(e.timerSeq(), null);
                    }
                }
                case TimerFired e -> closeTimer(e.timerSeq());
                case TimerCanceled e -> closeTimer(e.timerSeq());
                case SignalReceived e -> {
                    if (e.requestId() != null) {
                        Long earlier = seqBySignalRequestId.putIfAbsent(e.requestId(), seq);
                        if (earlier != null) {
                            violation("signal requestId " + e.requestId() + " already recorded at seq " + earlier);
                        }
                    }
                }
                case WorkflowExecutionCompleted e -> terminalSeq = seq;
                case WorkflowExecutionFailed e -> terminalSeq = seq;
            }
        }

        private void closeWorkflowTask(HistoryEvent event, long scheduledSeq, long startedSeq) {
            boolean matches = openTaskScheduledSeq != null && openTaskScheduledSeq == scheduledSeq
                    && openTaskStartedSeq != null && openTaskStartedSeq == startedSeq;
            if (!matches) {
                violation(event.eventType() + " does not match the started workflow task (open: scheduled="
                        + openTaskScheduledSeq + ", started=" + openTaskStartedSeq + ")");
            }
            openTaskScheduledSeq = null;
            openTaskStartedSeq = null;
        }

        private void closeActivity(long scheduledSeq) {
            if (!activityClosedAt.containsKey(scheduledSeq)) {
                violation("no ActivityTaskScheduled at seq " + scheduledSeq);
                return;
            }
            Long closedAt = activityClosedAt.get(scheduledSeq);
            if (closedAt != null) {
                violation("activity scheduled at seq " + scheduledSeq + " already closed at seq " + closedAt);
                return;
            }
            activityClosedAt.put(scheduledSeq, seq);
        }

        private void closeTimer(long timerSeq) {
            if (!timerClosedAt.containsKey(timerSeq)) {
                violation("no TimerStarted for timer " + timerSeq);
                return;
            }
            Long closedAt = timerClosedAt.get(timerSeq);
            if (closedAt != null) {
                violation("timer " + timerSeq + " already closed at seq " + closedAt);
                return;
            }
            timerClosedAt.put(timerSeq, seq);
        }

        private void violation(String message) {
            violations.add("seq " + seq + ": " + message);
        }
    }
}

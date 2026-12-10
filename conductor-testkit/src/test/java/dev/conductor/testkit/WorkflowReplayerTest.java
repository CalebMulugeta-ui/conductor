package dev.conductor.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.HistoryEvent;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Replay against hand-built histories; no server involved. */
class WorkflowReplayerTest {

    /** charge → ship, the "v1" code that recorded the histories below. */
    private static final WorkflowFunction ORDER = (ctx, input) -> {
        String receipt = ctx.executeActivity("charge", input);
        return ctx.executeActivity("ship", receipt);
    };

    private final List<HistoryEvent> history = new ArrayList<>();

    private WorkflowReplayerTest event(String type, String attributesJson) {
        history.add(HistoryEvent.newBuilder().setSeq(history.size() + 1).setEventType(type)
                .setAttributesJson(attributesJson).build());
        return this;
    }

    private WorkflowReplayerTest started() {
        return event("WorkflowExecutionStarted", "{\"workflowType\":\"Order\",\"taskQueue\":\"q\",\"input\":{\"id\":7}}")
                .event("WorkflowTaskScheduled", "{}")
                .event("WorkflowTaskStarted", "{\"scheduledSeq\":2,\"workerIdentity\":\"w\"}");
    }

    /** Appends WorkflowTaskCompleted + ActivityTaskScheduled; returns this for chaining. */
    private WorkflowReplayerTest scheduled(long activitySeq, String type) {
        long wtScheduled = history.size() - 1;
        return event("WorkflowTaskCompleted", "{\"scheduledSeq\":" + wtScheduled + ",\"startedSeq\":" + history.size() + "}")
                .event("ActivityTaskScheduled", "{\"activitySeq\":" + activitySeq + ",\"activityType\":\"" + type + "\"}");
    }

    private WorkflowReplayerTest completed(String resultJson) {
        long scheduledSeq = history.size(); // the ActivityTaskScheduled just appended
        return event("ActivityTaskCompleted", "{\"scheduledSeq\":" + scheduledSeq + ",\"result\":" + resultJson
                + ",\"attempt\":1}")
                .event("WorkflowTaskScheduled", "{}")
                .event("WorkflowTaskStarted", "{\"scheduledSeq\":" + (history.size()) + ",\"workerIdentity\":\"w\"}");
    }

    private WorkflowTaskResult replay(WorkflowFunction code) {
        return WorkflowReplayer.replay(code, "wf-1", history);
    }

    private static String text(Command command) {
        return command.toString();
    }

    @Test
    void firstRunSchedulesTheFirstActivityWithTheWorkflowInput() {
        WorkflowTaskResult result = started().replay(ORDER);

        assertThat(result.failure()).isNull();
        assertThat(result.commands()).singleElement().satisfies(c -> {
            assertThat(c.getScheduleActivity().getActivitySeq()).isEqualTo(1);
            assertThat(c.getScheduleActivity().getActivityType()).isEqualTo("charge");
            assertThat(c.getScheduleActivity().getInput().getData().toString(StandardCharsets.UTF_8))
                    .isEqualTo("{\"id\":7}");
        });
    }

    @Test
    void recordedResultsAreReturnedWithoutRunningOrSchedulingTheActivityAgain() {
        WorkflowTaskResult result = started().scheduled(1, "charge").completed("\"r-1\"").replay(ORDER);

        assertThat(result.failure()).isNull();
        assertThat(result.commands()).singleElement().satisfies(c -> {
            assertThat(c.getScheduleActivity().getActivitySeq()).isEqualTo(2);
            assertThat(c.getScheduleActivity().getInput().getData().toString(StandardCharsets.UTF_8))
                    .isEqualTo("\"r-1\"");
        });
    }

    @Test
    void workflowCompletesOnceEveryActivityHasAResult() {
        WorkflowTaskResult result = started().scheduled(1, "charge").completed("\"r-1\"")
                .scheduled(2, "ship").completed("\"shipped\"").replay(ORDER);

        assertThat(result.failure()).isNull();
        assertThat(result.commands()).singleElement()
                .satisfies(c -> assertThat(c.getCompleteWorkflow().getResult().getData()
                        .toString(StandardCharsets.UTF_8)).isEqualTo("\"shipped\""));
    }

    @Test
    void waitingOnAScheduledActivityProducesNoCommands() {
        WorkflowTaskResult result = started().scheduled(1, "charge")
                .event("WorkflowTaskScheduled", "{}").replay(ORDER);

        assertThat(result.failure()).isNull();
        assertThat(result.commands()).isEmpty();
    }

    @Test
    void anExceptionInWorkflowCodeFailsTheWorkflowNotTheTask() {
        WorkflowTaskResult result = started().replay((ctx, input) -> {
            throw new IllegalStateException("bad input");
        });

        assertThat(result.failure()).isNull();
        assertThat(result.commands()).singleElement().satisfies(c ->
                assertThat(c.getFailWorkflow().getFailure().getMessage()).isEqualTo("bad input"));
    }

    @Test
    void aNonRetryableExceptionInWorkflowCodeFailsTheWorkflowWithItsOwnType() {
        // A class name is language-specific; an explicit type is the portable contract (the Python SDK agrees).
        WorkflowTaskResult result = started().replay((ctx, input) -> {
            throw new NonRetryableException("OrderFailed", "out of stock");
        });

        assertThat(result.commands()).singleElement().satisfies(c ->
                assertThat(c.getFailWorkflow().getFailure().getType()).isEqualTo("OrderFailed"));
    }

    @Test
    void aDifferentActivityAtARecordedSeqIsNonDeterministic() {
        WorkflowFunction changed = (ctx, input) -> ctx.executeActivity("refund", input);

        WorkflowTaskResult result = started().scheduled(1, "charge").completed("\"r-1\"").replay(changed);

        assertThat(result.commands()).as("nothing is sent: the task fails instead").isEmpty();
        assertThat(result.failure().getType()).isEqualTo("NonDeterminismError");
        assertThat(result.failure().getMessage())
                .contains("seq 1").contains("'charge'").contains("'refund'");
    }

    @Test
    void codeThatFinishesBeforeReachingRecordedActivitiesIsNonDeterministic() {
        WorkflowFunction shortened = (ctx, input) -> ctx.executeActivity("charge", input);

        WorkflowTaskResult result = started().scheduled(1, "charge").completed("\"r-1\"")
                .scheduled(2, "ship").completed("\"shipped\"").replay(shortened);

        assertThat(result.commands()).isEmpty();
        assertThat(result.failure().getType()).isEqualTo("NonDeterminismError");
        assertThat(result.failure().getMessage()).contains("seq 2").contains("'ship'");
    }

    @Test
    void workflowCodeCannotSwallowANonDeterminismError() {
        WorkflowFunction swallowing = (ctx, input) -> {
            try {
                return ctx.executeActivity("refund", input);
            } catch (Exception e) {
                return "\"swallowed\"";
            }
        };

        WorkflowTaskResult result = started().scheduled(1, "charge").completed("\"r-1\"").replay(swallowing);

        assertThat(result.failure()).isNotNull();
        assertThat(result.commands()).isEmpty();
    }

    @Test
    void replayIsRepeatableAndNeverReRunsCompletedWork() {
        AtomicInteger bodyRuns = new AtomicInteger();
        WorkflowFunction counting = (ctx, input) -> {
            bodyRuns.incrementAndGet();
            return ORDER.run(ctx, input);
        };
        started().scheduled(1, "charge").completed("\"r-1\"");

        List<String> first = replay(counting).commands().stream().map(WorkflowReplayerTest::text).toList();
        List<String> second = replay(counting).commands().stream().map(WorkflowReplayerTest::text).toList();

        assertThat(first).isEqualTo(second);
        assertThat(bodyRuns.get()).as("the function body re-runs on every replay (that is the model)").isEqualTo(2);
    }
}

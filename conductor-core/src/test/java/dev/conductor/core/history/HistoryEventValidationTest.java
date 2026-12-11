package dev.conductor.core.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import org.junit.jupiter.api.Test;

/** Events validate their own invariants at construction, so an invalid event can never be recorded. */
class HistoryEventValidationTest {

    @Test
    void startedRequiresTypeAndQueue() {
        assertThatThrownBy(() -> new WorkflowExecutionStarted(" ", "q", null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WorkflowExecutionStarted("T", null, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void startedTraceContextIsNeverNullAndCannotBeChangedAfterwards() {
        assertThat(new WorkflowExecutionStarted("T", "q", null).traceContext()).isEmpty();
        assertThat(new WorkflowExecutionStarted("T", "q", null, null).traceContext()).isEmpty();

        var carrier = new java.util.HashMap<String, String>();
        carrier.put("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
        var started = new WorkflowExecutionStarted("T", "q", null, carrier);
        carrier.clear();

        assertThat(started.traceContext()).containsKey("traceparent");
        assertThatThrownBy(() -> started.traceContext().put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void seqReferencesMustBePositive() {
        assertThatThrownBy(() -> new WorkflowTaskStarted(0, "w"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ActivityTaskCompleted(-1, null, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ActivityTaskScheduled(0, "a", "q", null, ActivityOptions.defaults()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void attemptMustBeAtLeastOne() {
        assertThatThrownBy(() -> new ActivityTaskCompleted(5, null, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ActivityTaskFailed(5, new Failure("E", "m"), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void failuresAreRequiredWhereTheyDescribeTheOutcome() {
        assertThatThrownBy(() -> new WorkflowExecutionFailed(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ActivityTaskFailed(5, null, 1)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void payloadRequiresJsonText() {
        assertThatThrownBy(() -> new Payload(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Payload("  ")).isInstanceOf(IllegalArgumentException.class);
    }
}
